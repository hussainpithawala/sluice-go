// Package dlq provides dead-letter queue processing with pluggable strategies.
package dlq

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/hussainpithawala/sluice-go/internal/shield"
	"github.com/hussainpithawala/sluice-go/sink"
)

// Strategy enumerates the dead-letter processing modes.
type Strategy int

const (
	// Ignore logs each dead-letter record and discards it.
	Ignore Strategy = iota
	// Upsert re-runs the WriteContract with Upsert=true and BulkWrites.
	Upsert
	// ReInsert mutates the key and pushes the record back to the dirty queue.
	ReInsert
)

func (s Strategy) String() string {
	switch s {
	case Ignore:
		return "ignore"
	case Upsert:
		return "upsert"
	case ReInsert:
		return "reinsert"
	default:
		return "unknown"
	}
}

// WriteContract is the domain function that transforms a correlation key and
// payload into a WriteModel ready for BulkWrite assembly.
type WriteContract func(correlationKey string, payload []byte) (*sink.WriteModel, error)

// MetricsRecorder is the subset of telemetry methods the DLQ processor needs.
type MetricsRecorder interface {
	RecordDLQProcess(namespace, strategy string, processed, succeeded, failed int)
	RecordDLQParked(namespace string, band, count int)
}

// Result carries the outcome of a ProcessDLQ invocation.
type Result struct {
	Processed int // total records handled across all bands
	Succeeded int // successfully committed/re-queued
	Failed    int // records that failed during DLQ processing
	Parked    int // records parked (exceeded MaxDLQAttempts)
}

// Config holds DLQ processor options.
type Config struct {
	Strategy       Strategy
	MaxBatchSize   int
	KeyMutator     func(string) string
	Logger         *slog.Logger
	LockTTL        time.Duration // >0 enables a per-band SET NX PX advisory lock; only one replica processes a band's DLQ per tick
	BackoffBase    time.Duration // base delay for exponential backoff on failed DLQ replays; 0 disables backoff
	BackoffMax     time.Duration // cap on backoff delay; 0 defaults to 1h
	MaxDLQAttempts int           // >0: park (commit) keys that exceed this many replay attempts; 0 = unlimited
}

// Processor drains and handles dead-letter records.
type Processor struct {
	shield   *shield.Shield
	sink     sink.FlushSink
	contract WriteContract
	metrics  MetricsRecorder
	cfg      Config
}

// NewProcessor constructs a DLQ Processor.
func NewProcessor(
	sh *shield.Shield,
	sk sink.FlushSink,
	contract WriteContract,
	metrics MetricsRecorder,
	cfg Config,
) *Processor {
	if cfg.MaxBatchSize <= 0 {
		cfg.MaxBatchSize = 1000
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.KeyMutator == nil {
		cfg.KeyMutator = DefaultKeyMutator
	}
	return &Processor{
		shield:   sh,
		sink:     sk,
		contract: contract,
		metrics:  metrics,
		cfg:      cfg,
	}
}

// Process drains DLQ records across all bands using the configured strategy.
// Iterates each band and processes batches until the DLQ is empty or ctx is cancelled.
func (p *Processor) Process(ctx context.Context) (*Result, error) {
	total := &Result{}

	for band := 0; band < p.shield.BandCount(); band++ {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		if err := p.lockedProcessBand(ctx, band, total); err != nil {
			return total, err
		}
	}

	p.metrics.RecordDLQProcess(
		p.shield.Namespace(), p.cfg.Strategy.String(),
		total.Processed, total.Succeeded, total.Failed,
	)
	return total, nil
}

func (p *Processor) lockedProcessBand(ctx context.Context, band int, total *Result) error {
	if p.cfg.LockTTL <= 0 {
		return p.processBand(ctx, band, total)
	}
	acquired, err := p.shield.TryDLQLock(ctx, band, p.cfg.LockTTL)
	if err != nil {
		return fmt.Errorf("dlq: lock band %d: %w", band, err)
	}
	if !acquired {
		p.cfg.Logger.Debug("dlq: skipping band, another replica holds the lock", "band", band)
		return nil
	}
	defer func() {
		if err := p.shield.ReleaseDLQLock(ctx, band); err != nil {
			p.cfg.Logger.Warn("dlq: release DLQ lock error", "band", band, "err", err)
		}
	}()
	return p.processBand(ctx, band, total)
}

func (p *Processor) processBand(ctx context.Context, band int, total *Result) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		records, err := p.shield.DrainDLQ(ctx, band, p.cfg.MaxBatchSize)
		if err != nil {
			return fmt.Errorf("dlq: drain band %d: %w", band, err)
		}
		if len(records) == 0 {
			return nil
		}

		before := total.Succeeded
		switch p.cfg.Strategy {
		case Ignore:
			err = p.handleIgnore(ctx, band, records, total)
		case Upsert:
			err = p.handleUpsert(ctx, band, records, total)
		case ReInsert:
			err = p.handleReInsert(ctx, band, records, total)
		}
		if err != nil {
			return err
		}
		if total.Succeeded == before {
			return nil
		}
	}
}

func (p *Processor) handleIgnore(ctx context.Context, band int, records []shield.FlushRecord, total *Result) error {
	keys := make([]string, len(records))
	for i, rec := range records {
		keys[i] = rec.CorrelationKey
	}
	p.cfg.Logger.Info("dlq: ignoring records", "band", band, "count", len(keys))

	if err := p.shield.CommitDLQKeys(ctx, band, keys); err != nil {
		return fmt.Errorf("dlq: commit ignore band %d: %w", band, err)
	}
	total.Processed += len(records)
	total.Succeeded += len(records)
	return nil
}

func (p *Processor) handleUpsert(ctx context.Context, band int, records []shield.FlushRecord, total *Result) error {
	models := make([]sink.WriteModel, 0, len(records))
	corrKeys := make([]string, 0, len(records))
	var contractFailedKeys []string

	for _, rec := range records {
		wm, err := p.contract(rec.CorrelationKey, rec.Payload)
		if err != nil {
			p.cfg.Logger.Warn("dlq: contract error during upsert — terminal, removing from DLQ",
				"correlation_key", rec.CorrelationKey,
				"error", err,
			)
			total.Processed++
			total.Failed++
			contractFailedKeys = append(contractFailedKeys, rec.CorrelationKey)
			continue
		}
		wm.Upsert = true
		models = append(models, sink.WriteModel{
			CorrelationKey: rec.CorrelationKey,
			Filter:         wm.Filter,
			Update:         wm.Update,
			Upsert:         true,
			Many:           wm.Many,
		})
		corrKeys = append(corrKeys, rec.CorrelationKey)
	}

	if len(contractFailedKeys) > 0 {
		_ = p.shield.CommitDLQKeys(ctx, band, contractFailedKeys)
	}

	if len(models) == 0 {
		return nil
	}

	result, err := p.sink.BulkWrite(ctx, models)
	if err != nil {
		return fmt.Errorf("dlq: bulk write band %d: %w", band, err)
	}

	if err := sink.CheckAttribution(models, result); err != nil {
		p.cfg.Logger.Error("dlq: upsert aborted due to unattributed sink error",
			"err", err, "band", band)
		return fmt.Errorf("dlq: attribution check failed band %d: %w", band, err)
	}

	failedKeys := make(map[string]bool)
	if result != nil {
		var permanentCount, transientCount int
		sample := make([]string, 0, 5)
		for _, se := range result.Errors {
			failedKeys[se.CorrelationKey] = true
			if se.IsPermanent() {
				permanentCount++
			} else {
				transientCount++
			}
			if len(sample) < 5 {
				sample = append(sample, se.CorrelationKey)
			}
		}
		if len(failedKeys) > 0 {
			p.cfg.Logger.Warn("dlq: upsert batch had failures",
				"band", band, "total", len(failedKeys),
				"permanent", permanentCount, "transient", transientCount,
				"sample_keys", sample)
		}
	}
	successKeys := make([]string, 0, len(corrKeys))
	for _, k := range corrKeys {
		if !failedKeys[k] {
			successKeys = append(successKeys, k)
		}
	}
	if len(successKeys) > 0 {
		if commitErr := p.shield.CommitDLQKeys(ctx, band, successKeys); commitErr != nil {
			return fmt.Errorf("dlq: commit upsert band %d: %w", band, commitErr)
		}
	}
	parked := p.deferFailedKeys(ctx, band, records, failedKeys)
	total.Processed += len(corrKeys)
	total.Succeeded += len(successKeys)
	total.Parked += parked
	total.Failed += len(failedKeys) - parked
	return nil
}

func (p *Processor) handleReInsert(ctx context.Context, band int, records []shield.FlushRecord, total *Result) error {
	committable := make([]string, 0, len(records))
	var failedKeys []string

	for _, rec := range records {
		newKey := p.cfg.KeyMutator(rec.CorrelationKey)
		if _, err := p.shield.Write(ctx, newKey, rec.Payload, nil); err != nil {
			failedKeys = append(failedKeys, rec.CorrelationKey)
			total.Processed++
			total.Failed++
			continue
		}
		committable = append(committable, rec.CorrelationKey)
	}

	if len(failedKeys) > 0 {
		p.cfg.Logger.Warn("dlq: reinsert batch had write failures",
			"band", band, "failed", len(failedKeys))
		failedSet := make(map[string]bool, len(failedKeys))
		for _, k := range failedKeys {
			failedSet[k] = true
		}
		parked := p.deferFailedKeys(ctx, band, records, failedSet)
		total.Failed -= parked
		total.Parked += parked
	}

	if len(committable) > 0 {
		if err := p.shield.CommitDLQKeys(ctx, band, committable); err != nil {
			return fmt.Errorf("dlq: commit reinsert band %d: %w", band, err)
		}
	}

	total.Processed += len(committable)
	total.Succeeded += len(committable)
	return nil
}

// deferFailedKeys persists attempt counts and applies optional exponential
// backoff to keys that failed during DLQ replay, parking keys that exceed
// MaxDLQAttempts. When BackoffBase is zero the attempt count is still
// persisted (retryAt = now) so MaxDLQAttempts works standalone.
// Returns the count of parked keys.
func (p *Processor) deferFailedKeys(ctx context.Context, band int, records []shield.FlushRecord, failedSet map[string]bool) int {
	if len(failedSet) == 0 {
		return 0
	}

	deferKeys := make([]string, 0, len(failedSet))
	deferAttempts := make([]int, 0, len(failedSet))
	deferRetryAt := make([]float64, 0, len(failedSet))
	var parkedKeys []string

	for _, rec := range records {
		if !failedSet[rec.CorrelationKey] {
			continue
		}
		attempt := rec.DLQAttempts + 1
		if p.cfg.MaxDLQAttempts > 0 && attempt > p.cfg.MaxDLQAttempts {
			parkedKeys = append(parkedKeys, rec.CorrelationKey)
			continue
		}
		var retryAt float64
		if p.cfg.BackoffBase > 0 {
			delay := backoffDelay(p.cfg.BackoffBase, p.cfg.BackoffMax, attempt)
			retryAt = float64(time.Now().Add(delay).UnixMilli())
		} else {
			retryAt = float64(time.Now().UnixMilli())
		}
		deferKeys = append(deferKeys, rec.CorrelationKey)
		deferAttempts = append(deferAttempts, attempt)
		deferRetryAt = append(deferRetryAt, retryAt)
	}

	if len(deferKeys) > 0 {
		if err := p.shield.DeferDLQKeys(ctx, band, deferKeys, deferAttempts, deferRetryAt); err != nil {
			p.cfg.Logger.Warn("dlq: failed to defer keys for backoff", "band", band, "err", err)
		}
	}

	if len(parkedKeys) > 0 {
		p.cfg.Logger.Warn("dlq: parking keys — exceeded max DLQ attempts",
			"band", band, "count", len(parkedKeys), "max_attempts", p.cfg.MaxDLQAttempts)
		_ = p.shield.ParkDLQKeys(ctx, band, parkedKeys)
		p.metrics.RecordDLQParked(p.shield.Namespace(), band, len(parkedKeys))
	}

	return len(parkedKeys)
}

func backoffDelay(base, max time.Duration, attempt int) time.Duration {
	if max <= 0 {
		max = time.Hour
	}
	d := base
	for i := 1; i < attempt; i++ {
		d *= 2
		if d > max {
			return max
		}
	}
	if d > max {
		return max
	}
	return d
}

// DefaultKeyMutator appends a timestamp suffix to avoid key collision.
func DefaultKeyMutator(oldKey string) string {
	return fmt.Sprintf("%s_dlq_%d", oldKey, time.Now().UnixNano())
}
