package sluice

import (
	"context"
	"crypto/tls"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/hussainpithawala/sluice-go/internal/broadcast"
	"github.com/hussainpithawala/sluice-go/internal/engine"
	"github.com/hussainpithawala/sluice-go/internal/localjournal"
	"github.com/hussainpithawala/sluice-go/internal/shield"
	"github.com/hussainpithawala/sluice-go/sink"
	"github.com/hussainpithawala/sluice-go/source"
)

// ─── Core Structures ─────────────────────────────────────────────────────────

// Sluice is the main entry point. Safe for concurrent use.
// Construct via New().Build() — never instantiate directly.
type Sluice struct {
	cfg               Config
	shield            *shield.Shield
	engine            *engine.Engine
	sk                sink.FlushSink
	src               source.Source
	writeContract     WriteContract
	readContract      ReadContract
	indexContract     IndexContract
	readBulkContract  ReadBulkContract
	indexBulkContract IndexBulkContract
	metrics           MetricsRecorder
	closed            atomic.Bool
	dlqCancel         context.CancelFunc
	dlqDone           chan struct{}
	gaugeCancel       context.CancelFunc
	gaugeDone         chan struct{}
	sweepCancel       context.CancelFunc
	sweepDone         chan struct{}
	// L1 Local Journal (nil if Mode == Off)
	local        *localjournal.Cache
	broadcastSub *broadcast.Subscriber
}

// Builder assembles a Sluice instance with a fluent API.
type Builder struct {
	cfg           Config
	sk            sink.FlushSink
	src           source.Source
	writeContract WriteContract
	//nolint:unused
	readContract  ReadContract
	indexContract IndexContract
	callback      OnFlushCallback
	//nolint:unused
	namespace     string
	localCacheCfg localjournal.LocalCacheConfig

	readBulkContract  ReadBulkContract  // Phase 1
	indexBulkContract IndexBulkContract // Phase 1
}

// ─── Configuration ───────────────────────────────────────────────────────────

// Config holds every tunable for the library.
// Construct via the Builder — do not instantiate directly.
type Config struct {
	Namespace          string
	BandCount          int
	FlushWindow        time.Duration
	FlushTimeout       time.Duration // Explicit flush context timeout; zero falls back to FlushWindow*4
	MaxBatchSize       int
	KeyTTL             time.Duration // In-flight dirty key TTL
	ActivityWindow     time.Duration // Hot correlation_key session TTL (default 4h)
	DegradedModeDirect bool
	HotAwareFlush      bool          // Extend TTL on successful commit
	FlushLock          bool          // Acquire a per-band Redis advisory lock before flushing
	AdaptiveBatch      bool          // Enable adaptive batch sizing based on flush duration
	ContentDedup       bool          // Enable xxHash64 payload deduplication
	IdempotencyTTL     time.Duration // TTL for WriteIdempotent keys
	MaxRetryAttempts   int           // 0 = unlimited retries (default); >0 = dead-letter after N transient failures

	Redis   RedisConfig
	Metrics MetricsRecorder

	BatchedWrites    bool
	WriteBatchSize   int
	WriteBatchWindow time.Duration

	DLQAutoProcess     bool
	DLQProcessInterval time.Duration
	DLQProcessStrategy DLQStrategy
	DLQTTL             time.Duration // 0 = 7 days (default); how long dead-letter payload hashes are kept
	DLQLock            bool          // acquire a per-band advisory lock so only one replica processes a band's DLQ per tick
	DLQBackoffBase     time.Duration // base delay for exponential backoff on failed DLQ replays; 0 disables
	DLQBackoffMax      time.Duration // cap on backoff delay; 0 defaults to 1h
	DLQMaxAttempts     int           // >0: park keys exceeding this many replay attempts; 0 = unlimited

	// HotSetSampleInterval controls how often the hot set size gauge is
	// sampled via SCAN (0 → 30s default, negative disables).
	HotSetSampleInterval time.Duration

	// IndexSweepInterval controls how often one band's secondary indexes are
	// fully swept for members whose payload has expired (0 → 15s default,
	// negative disables). A full pass over all bands takes BandCount
	// intervals. This is a safety net; expired entries are normally pruned
	// within about a second via the index expiry queue.
	IndexSweepInterval time.Duration

	// Single-key contracts
	ReadContract  ReadContract
	IndexContract IndexContract

	// Bulk-key contracts (Phase 1)
	ReadBulkContract  ReadBulkContract
	IndexBulkContract IndexBulkContract
}

// RedisConfig holds Redis connectivity parameters.
type RedisConfig struct {
	Network      string
	Addrs        []string
	ClusterMode  bool
	Username     string
	Password     string
	DB           int
	DialTimeout  time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
	PoolSize     int
	TLSConfig    *tls.Config
}

// ─── Domain Contracts ────────────────────────────────────────────────────────

// WriteContract is the domain function the caller contributes for the write path.
type WriteContract func(correlationKey string, payload []byte) (*WriteModel, error)

// ReadContract translates a correlation key into a datastore-agnostic ReadModel.
type ReadContract func(correlationKey string) (*source.ReadModel, error)

// IndexContract extracts secondary index fields from a payload.
type IndexContract func(correlationKey string, payload []byte) (map[string]interface{}, error)

// =============================================================================
// BULK READ FOUNDATION (Phase 1)
// =============================================================================

// ReadBulkContract translates a parent/lookup key into a bulk read execution plan.
type ReadBulkContract func(lookupKey string) (*source.BulkReadModel, error)

// IndexBulkContract extracts secondary index fields from multiple payloads simultaneously.
// Returns a map of correlationKey -> indexFields.
// This allows sluice to pipeline all SADD/ZADD operations into a single Redis transaction.
type IndexBulkContract func(results []source.BulkReadResult) (map[string]map[string]interface{}, error)

// ─── Write Path Models ───────────────────────────────────────────────────────

// WriteModel is the fully resolved upsert instruction returned by a WriteContract.
type WriteModel struct {
	Filter interface{}
	Update interface{}
	Upsert bool
	Many   bool // When true, the sink applies UpdateMany / multi-row UPDATE.
}

// FlushRecord is the internal unit that travels through the pipeline.
type FlushRecord struct {
	CorrelationKey string
	Payload        []byte
	ReceivedAt     time.Time
}

// OnFlushCallback is invoked after every BulkWrite attempt.
type OnFlushCallback func(correlationKeys []string, result *BulkWriteResult, err error)

// BulkWriteResult carries the outcome of a sink BulkWrite call.
type BulkWriteResult struct {
	InsertedCount int64
	MatchedCount  int64
	ModifiedCount int64
	UpsertedCount int64
	Errors        []SinkError
}

// SinkError ties a write failure back to its originating correlation key.
type SinkError struct {
	CorrelationKey string
	Code           int
	Err            error
}

// ErrCodeDuplicateKey is the MongoDB / AWS DocumentDB error code for a unique-index violation.
const ErrCodeDuplicateKey = 11000

// ─── DLQ Models ──────────────────────────────────────────────────────────────

// DLQStrategy selects how dead-letter records are processed.
type DLQStrategy int

const (
	DLQIgnore DLQStrategy = iota
	DLQUpsert
	DLQReInsert
)

// DLQResult carries the outcome of a ProcessDLQ invocation.
type DLQResult struct {
	Processed int
	Succeeded int
	Failed    int
	Parked    int
}

// DLQOption configures the behaviour of ProcessDLQ.
type DLQOption func(*dlqOptions)

type dlqOptions struct {
	maxBatchSize int
	keyMutator   func(string) string
	logger       *slog.Logger
}

// ─── Drain Models ────────────────────────────────────────────────────────────

// DrainResult describes the outcome of a shutdown drain.
// Flushed + Abandoned + DeadLettered equals the number of dirty records that
// existed when the drain started (approximate when multiple pods share a band).
type DrainResult struct {
	RecordsFlushed      int64 // committed to the sink during the drain
	RecordsDeadLettered int64 // moved to the DLQ during the drain (permanent failures)
	RecordsAbandoned    int64 // still dirty in Redis when the drain stopped (recoverable by the next instance)
	FinalError          error // last flush error, or ctx error on timeout; nil if complete
}

// ─── Query Models ────────────────────────────────────────────────────────────

// Query defines the parameters for a compound lookup against the Redis journal.
type Query struct {
	Equality map[string]string
	RangeMin map[string]float64
	RangeMax map[string]float64
}

// QueryResult represents a single record returned by a Query operation.
type QueryResult struct {
	CorrelationKey string
	Payload        []byte
}
