// Package shield manages all Redis interactions on behalf of sluice.
// No Redis type leaks beyond this package boundary.
package shield

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

// Sorted-set score bounds for ZRANGEBYSCORE queries.
const (
	scoreNegInf = "-inf"
	scorePosInf = "+inf"
)

func defaultDLQTTL(d time.Duration) time.Duration {
	if d <= 0 {
		return 7 * 24 * time.Hour
	}
	return d
}

// New initialises the Redis client and validates connectivity.
func New(cfg RedisConfig, namespace string, bandCount int, keyTTL time.Duration, activityWindow time.Duration, dlqTTL time.Duration, indexEnabled bool) (*Shield, error) {
	if strings.ContainsAny(namespace, "{}") {
		// A '{' anywhere in namespace would hijack Redis Cluster's hash-tag
		// parsing (only the substring between the FIRST '{' and the next '}'
		// in a key is hashed), silently breaking the {band} co-location
		// atomicWriteLua depends on. Reject up front rather than let this
		// surface as an intermittent CROSSSLOT error later.
		return nil, fmt.Errorf("sluice/shield: namespace %q must not contain '{' or '}' — "+
			"this would interfere with cluster hash-tag routing", namespace)
	}

	applyDefaults(&cfg)
	if len(cfg.Addrs) == 0 {
		return nil, fmt.Errorf("sluice/shield: at least one address is required")
	}

	var client redis.UniversalClient
	if cfg.ClusterMode {
		if cfg.DB != 0 {
			// Cluster-mode-enabled deployments only expose DB 0. Silently
			// ignoring a nonzero DB here would look like it took effect.
			return nil, fmt.Errorf("sluice/shield: DB must be 0 in cluster mode, got %d", cfg.DB)
		}
		// Username must be passed explicitly: go-redis only sends the two-arg
		// AUTH <user> <pass> form when Username is set. Omitting it sends
		// AUTH <pass>, which authenticates as the "default" ACL user and
		// silently ignores the configured user — this works by accident on
		// deployments that don't enforce per-user ACLs, and fails confusingly
		// on ElastiCache RBAC, which does.
		client = redis.NewClusterClient(&redis.ClusterOptions{
			Addrs: cfg.Addrs, Username: cfg.Username, Password: cfg.Password,
			DialTimeout: cfg.DialTimeout, ReadTimeout: cfg.ReadTimeout,
			WriteTimeout: cfg.WriteTimeout, PoolSize: cfg.PoolSize, TLSConfig: cfg.TLSConfig,
		})
	} else {
		client = redis.NewClient(&redis.Options{
			Network: cfg.Network, Addr: cfg.Addrs[0],
			Username: cfg.Username, Password: cfg.Password, DB: cfg.DB,
			DialTimeout: cfg.DialTimeout, ReadTimeout: cfg.ReadTimeout,
			WriteTimeout: cfg.WriteTimeout, PoolSize: cfg.PoolSize, TLSConfig: cfg.TLSConfig,
		})
	}
	ctx, cancel := context.WithTimeout(context.Background(), cfg.DialTimeout)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("sluice/shield: ping: %w", err)
	}
	// Pre-load the write and hydrate scripts so pipelines can use EVALSHA
	// without sending the full script text on every batch. For cluster
	// clients, go-redis broadcasts SCRIPT LOAD to all nodes known at this
	// point. That is an optimisation, not a correctness requirement: every
	// EVALSHA call site reloads and retries on NOSCRIPT, which covers shards
	// added later (resharding) and caches flushed by a restart or failover.
	writeScript := redis.NewScript(atomicWriteLua)
	dedupScript := redis.NewScript(atomicDedupWriteLua)
	hydrateScript := redis.NewScript(hydrateLua)
	clearIxpScript := redis.NewScript(clearIndexPendingLua)
	if err := writeScript.Load(ctx, client).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("sluice/shield: script load: %w", err)
	}
	if err := dedupScript.Load(ctx, client).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("sluice/shield: dedup script load: %w", err)
	}
	if err := hydrateScript.Load(ctx, client).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("sluice/shield: hydrate script load: %w", err)
	}
	if err := clearIxpScript.Load(ctx, client).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("sluice/shield: clear-index-pending script load: %w", err)
	}
	return &Shield{
		client:               client,
		namespace:            namespace,
		bandCount:            bandCount,
		keyTTL:               keyTTL,
		activityWindow:       activityWindow,
		dlqTTL:               defaultDLQTTL(dlqTTL),
		indexEnabled:         indexEnabled,
		writeScript:          writeScript,
		dedupScript:          dedupScript,
		hydrateScript:        hydrateScript,
		clearIndexPendScript: clearIxpScript,
		commitScript:         redis.NewScript(commitFlushedLua),
		deadLetterScript:     redis.NewScript(deadLetterIfUnchangedLua),
		extendTTLScript:      redis.NewScript(extendTTLLua),
	}, nil
}

// Write atomically stores payload and marks the correlation key dirty.
//
// When batching is enabled, the write is handed to the background batcher
// and pipelined with others, but Write still returns only once this entry's
// own journal write has executed, with its real error. A nil return always
// means the payload is durably in the journal — never merely buffered — so
// callers can safely ack upstream (Kafka/SQS), and a failed batch surfaces
// as an error (and degraded mode) instead of being dropped.
//
// If ctx ends while waiting, Write returns ctx.Err(); the entry may still be
// written afterwards, so the caller's retry is a harmless duplicate upsert.
func (s *Shield) Write(ctx context.Context, correlationKey string, payload []byte, opts *WriteOpts) (WriteResult, error) {
	return s.writeWithKind(ctx, correlationKey, payload, broadcastKindUpsert, opts)
}

// writeWithKind is the shared core of Write and HotLoad. The kind selects
// the broadcast message type (upsert vs. seed); the journal write itself
// is identical in both cases.
func (s *Shield) writeWithKind(ctx context.Context, correlationKey string, payload []byte, kind broadcastKind, opts *WriteOpts) (WriteResult, error) {
	e := writeEntry{
		correlationKey: correlationKey,
		payload:        payload,
		ts:             float64(time.Now().UnixMilli()),
		kind:           kind,
	}
	if opts != nil {
		e.guardKey = opts.GuardKey
		e.guardTTLMs = opts.GuardTTLMs
	}

	done, batched, err := s.enqueueBatched(ctx, e)
	if err != nil {
		return WriteResult{}, err
	}
	if batched {
		select {
		case wr := <-done:
			return wr.result, wr.err
		case <-ctx.Done():
			return WriteResult{}, ctx.Err()
		}
	}

	if !s.broadcastEnabled {
		keys, args := s.writeScriptArgs(e)
		return s.runWriteScript(ctx, keys, args)
	}
	results, errs := s.pipelineWriteResults(ctx, []writeEntry{e})
	return results[0], errs[0]
}

// enqueueBatched hands e to the batcher. batched is false when batching is
// disabled, not yet started, or already stopped — the caller then writes
// directly, so a write never waits on a batcher that will not answer.
func (s *Shield) enqueueBatched(ctx context.Context, e writeEntry) (done <-chan writeResult, batched bool, err error) {
	if s.batchCh == nil {
		return nil, false, nil
	}
	s.batchMu.RLock()
	defer s.batchMu.RUnlock()
	if !s.batchRunning {
		return nil, false, nil
	}
	e.done = make(chan writeResult, 1)
	select {
	case s.batchCh <- e:
		return e.done, true, nil
	case <-ctx.Done():
		return nil, true, ctx.Err()
	}
}

// writeScriptArgs builds the KEYS and ARGV for the atomicWriteLua script call.
// When no guard key is set, only 2 KEYS are passed so KEYS[3] is nil in Lua.
func (s *Shield) writeScriptArgs(e writeEntry) (keys []string, args []interface{}) {
	keys = []string{s.payloadKey(e.correlationKey), s.dirtyKey(e.correlationKey)}
	tsStr := fmt.Sprintf("%.0f", e.ts)
	args = []interface{}{e.payload, tsStr, e.correlationKey}

	if e.guardKey != "" {
		keys = append(keys, e.guardKey)
		args = append(args, e.guardTTLMs) // ARGV[4]
	} else {
		args = append(args, "") // ARGV[4] unused but keeps positional alignment
	}

	if s.indexEnabled {
		args = append(args, "1") // ARGV[5]
	}
	return keys, args
}

// runWriteScript executes the write script directly (non-pipeline path) and
// parses the {code, e, v} reply.
func (s *Shield) runWriteScript(ctx context.Context, keys []string, args []interface{}) (WriteResult, error) {
	raw, err := s.writeScript.Run(ctx, s.client, keys, args...).Slice()
	if err != nil {
		return WriteResult{}, err
	}
	return parseWriteReply(raw)
}

// parseWriteReply converts a {code, e, v} Lua table into a WriteResult.
func parseWriteReply(raw []interface{}) (WriteResult, error) {
	if len(raw) < 3 {
		return WriteResult{}, fmt.Errorf("sluice/shield: unexpected write reply length %d", len(raw))
	}
	code, err := toInt(raw[0])
	if err != nil {
		return WriteResult{}, fmt.Errorf("sluice/shield: bad reply code: %w", err)
	}
	epoch, _ := toInt64(raw[1])
	seq := toString(raw[2])

	wr := WriteResult{
		Status:  code,
		Epoch:   epoch,
		Seq:     seq,
		Written: code == WriteCodeWritten,
	}
	if code == WriteCodeIdemDup {
		return wr, ErrDuplicateKey
	}
	return wr, nil
}

func toInt(v interface{}) (int, error) {
	switch n := v.(type) {
	case int64:
		return int(n), nil
	case string:
		return strconv.Atoi(n)
	default:
		return 0, fmt.Errorf("unsupported type %T", v)
	}
}

func toInt64(v interface{}) (int64, error) {
	switch n := v.(type) {
	case int64:
		return n, nil
	case string:
		return strconv.ParseInt(n, 10, 64)
	default:
		return 0, fmt.Errorf("unsupported type %T", v)
	}
}

func toString(v interface{}) string {
	switch s := v.(type) {
	case string:
		return s
	case int64:
		return strconv.FormatInt(s, 10)
	default:
		return fmt.Sprintf("%v", v)
	}
}

// pipelineWriteResults runs the journal write script for each entry (plus its
// broadcast XADD, when enabled) in one pipeline and returns each entry's own
// WriteResult and error, index-aligned with entries. Entries that hit NOSCRIPT
// are retried once after reloading the script.
func (s *Shield) pipelineWriteResults(ctx context.Context, entries []writeEntry) ([]WriteResult, []error) {
	results := make([]WriteResult, len(entries))
	errs := make([]error, len(entries))

	run := func(idx []int) {
		pipe := s.client.Pipeline()
		cmds := make([]*redis.Cmd, len(idx))
		for j, i := range idx {
			e := entries[i]
			keys, args := s.writeScriptArgs(e)
			cmds[j] = s.writeScript.EvalSha(ctx, pipe, keys, args...)
			s.enqueueBroadcast(ctx, pipe, e.correlationKey, int64(e.ts), e.kind, e.payload)
		}
		pipeCmds, _ := pipe.Exec(ctx)
		for j, i := range idx {
			if cmds[j].Err() != nil {
				errs[i] = cmds[j].Err()
			} else {
				raw, sliceErr := cmds[j].Slice()
				if sliceErr != nil {
					errs[i] = sliceErr
				} else {
					results[i], errs[i] = parseWriteReply(raw)
				}
			}
		}
		var bcastFailed int
		for _, c := range pipeCmds {
			if _, isXAdd := c.(*redis.StringCmd); isXAdd && c.Err() != nil {
				bcastFailed++
			}
		}
		if bcastFailed > 0 {
			slog.Warn("sluice/shield: broadcast XADD failed; journal writes unaffected",
				"namespace", s.namespace, "failed", bcastFailed)
		}
	}

	all := make([]int, len(entries))
	for i := range all {
		all[i] = i
	}
	run(all)

	var noscript []int
	for i, err := range errs {
		if err != nil && redis.HasErrorPrefix(err, "NOSCRIPT") {
			noscript = append(noscript, i)
		}
	}
	if len(noscript) > 0 {
		if err := s.writeScript.Load(ctx, s.client).Err(); err != nil {
			for _, i := range noscript {
				errs[i] = fmt.Errorf("sluice/shield: reload write script: %w", err)
			}
			return results, errs
		}
		run(noscript)
	}
	return results, errs
}

// WriteDedup handles xxHash64 deduplication in a separate, Valkey-safe Lua script.
// When opts is non-nil, the idempotency guard key is threaded into the script.
func (s *Shield) WriteDedup(ctx context.Context, correlationKey string, payload []byte, hash string, opts *WriteOpts) (WriteResult, error) {
	band := s.BandFor(correlationKey)
	tsStr := fmt.Sprintf("%.0f", float64(time.Now().UnixMilli()))

	keys := []string{s.payloadKey(correlationKey), s.dirtyKeyForBand(band)}

	var guardTtl string
	if opts != nil && opts.GuardKey != "" {
		keys = append(keys, opts.GuardKey)
		guardTtl = strconv.FormatInt(opts.GuardTTLMs, 10)
	}

	var indexFlag string
	if s.indexEnabled {
		indexFlag = "1"
	}

	raw, err := s.dedupScript.Run(ctx, s.client, keys,
		payload, tsStr, correlationKey, s.keyTTL.Milliseconds(), hash,
		guardTtl, indexFlag,
	).Slice()
	if err != nil {
		return WriteResult{}, err
	}

	wr, parseErr := parseWriteReply(raw)
	if parseErr != nil && !errors.Is(parseErr, ErrDuplicateKey) {
		return wr, parseErr
	}

	if wr.Written && s.broadcastEnabled {
		ts, _ := strconv.ParseInt(tsStr, 10, 64)
		_ = s.XAddBroadcast(ctx, correlationKey, ts, broadcastKindUpsert, payload)
	}

	return wr, parseErr
}

// UpdateIndexes maintains secondary indexes via a Go-side pipeline.
// No cjson, no Lua, completely Valkey-safe. The key's previous values are
// read first so it is removed from sets for values it no longer has.
func (s *Shield) UpdateIndexes(ctx context.Context, correlationKey string, indexes map[string]interface{}, ttl time.Duration) error {
	olds, err := s.indexValues(ctx, []string{correlationKey})
	if err != nil {
		return err
	}
	pipe := s.client.Pipeline()
	s.queueIndexUpdate(ctx, pipe, correlationKey, indexes, olds[0], ttl)
	_, err = pipe.Exec(ctx)
	return err
}

// ── Hot Marker Regime ───────────────────────────────────────────────────────

func (s *Shield) hotMarkerKey(correlationKey string) string {
	band := s.BandFor(correlationKey)
	return fmt.Sprintf("sl:%s:hot:{%d}:%s", s.namespace, band, correlationKey)
}

func (s *Shield) SetHotMarker(ctx context.Context, correlationKey string, ttl time.Duration) error {
	return s.client.Set(ctx, s.hotMarkerKey(correlationKey), "1", ttl).Err()
}

func (s *Shield) IsHot(ctx context.Context, correlationKey string) (bool, error) {
	n, err := s.client.Exists(ctx, s.hotMarkerKey(correlationKey)).Result()
	return n > 0, err
}

// CountHotMarkers returns the number of live hot markers in this namespace.
// It SCANs the keyspace (every master in cluster mode), so cost is
// O(keyspace) — call it from a low-frequency sampler, never a request path.
func (s *Shield) CountHotMarkers(ctx context.Context) (int, error) {
	return s.scanKeys(ctx, fmt.Sprintf("sl:%s:hot:*", s.namespace), nil)
}

// scanKeys SCANs every key matching pattern (every master in cluster mode,
// where a plain SCAN only covers one node), calling fn per page when non-nil.
// fn may run concurrently across masters. Returns the number of keys seen.
func (s *Shield) scanKeys(ctx context.Context, pattern string, fn func(context.Context, []string) error) (int, error) {
	scan := func(ctx context.Context, c redis.Cmdable) (int, error) {
		var n int
		var cursor uint64
		for {
			keys, next, err := c.Scan(ctx, cursor, pattern, 1000).Result()
			if err != nil {
				return n, err
			}
			n += len(keys)
			if fn != nil && len(keys) > 0 {
				if err := fn(ctx, keys); err != nil {
					return n, err
				}
			}
			if next == 0 {
				return n, nil
			}
			cursor = next
		}
	}

	cc, ok := s.client.(*redis.ClusterClient)
	if !ok {
		return scan(ctx, s.client)
	}
	var total atomic.Int64
	err := cc.ForEachMaster(ctx, func(ctx context.Context, c *redis.Client) error {
		n, err := scan(ctx, c)
		total.Add(int64(n))
		return err
	})
	return int(total.Load()), err
}

// ReadJournal fetches payload, remaining TTL, and the journal write version
// in one pipelined round-trip. Version is the ts assigned at write time and
// is the single ordering/versioning token shared by the L1 local journal,
// adapter ordering guards, and (Phase 2) broadcast messages.
func (s *Shield) ReadJournal(ctx context.Context, correlationKey string) (JournalRead, error) {
	key := s.payloadKey(correlationKey)
	pipe := s.client.Pipeline()
	hget := pipe.HGet(ctx, key, "p")
	pttl := pipe.PTTL(ctx, key)
	hts := pipe.HGet(ctx, key, "ts")

	_, err := pipe.Exec(ctx)
	if err != nil && !errors.Is(err, redis.Nil) {
		return JournalRead{}, err
	}

	payload, perr := hget.Result()
	if errors.Is(perr, redis.Nil) || payload == "" {
		return JournalRead{}, nil // not found
	}

	ttl, _ := pttl.Result()
	tsStr, _ := hts.Result()

	var version int64
	if tsStr != "" {
		if f, perr := strconv.ParseFloat(tsStr, 64); perr == nil {
			version = int64(f)
		}
	}

	return JournalRead{
		Payload: []byte(payload),
		PTTL:    ttl,
		Version: version,
		Found:   true,
	}, nil
}

// Use ReadJournal. Kept so v1.0.7 call sites compile unchanged.
func (s *Shield) ReadWithTTL(ctx context.Context, correlationKey string) ([]byte, time.Duration, bool, error) {
	jr, err := s.ReadJournal(ctx, correlationKey)
	return jr.Payload, jr.PTTL, jr.Found, err
}

// BulkGetTTL fetches the remaining PTTL for multiple correlation keys in a
// single Redis pipeline round-trip. All key formatting and pipeline execution
// are handled internally to maintain the shield abstraction.
func (s *Shield) BulkGetTTL(ctx context.Context, correlationKeys []string) (map[string]int64, error) {
	if len(correlationKeys) == 0 {
		return map[string]int64{}, nil
	}

	pipe := s.client.Pipeline()
	cmds := make(map[string]*redis.DurationCmd, len(correlationKeys))

	for _, ck := range correlationKeys {
		band := s.BandFor(ck)
		key := PayloadKey(s.namespace, band, ck)
		cmds[ck] = pipe.PTTL(ctx, key)
	}

	_, err := pipe.Exec(ctx)
	if err != nil {
		return nil, err
	}

	result := make(map[string]int64, len(correlationKeys))
	for ck, cmd := range cmds {
		result[ck] = cmd.Val().Milliseconds()
	}

	return result, nil
}

// SetNX implements exactly-once delivery via SETNX EX.
func (s *Shield) SetNX(ctx context.Context, key string, value interface{}, expiration time.Duration) (bool, error) {
	return s.client.SetNX(ctx, key, value, expiration).Result()
}

// HotLoad forces a payload into the journal, marks the key hot, and emits a
// kind=seed message so peer pods converge on the promoted key (RFC §5.4).
// The payload stays persistent until flushed; the flush then applies the
// ActivityWindow TTL because the key is hot.
func (s *Shield) HotLoad(ctx context.Context, correlationKey string, payload []byte) error {
	// 1. Journal write + seed broadcast (kind=seed distinguishes promotions
	//    from normal writes in stream telemetry).
	if _, err := s.writeWithKind(ctx, correlationKey, payload, broadcastKindSeed, nil); err != nil {
		return err
	}

	// 2. Set the hot marker so IsHot() returns true for this CRN.
	return s.SetHotMarker(ctx, correlationKey, s.activityWindow)
}

// Read fetches the payload from Redis. Returns (payload, isHot, error).
func (s *Shield) Read(ctx context.Context, correlationKey string) ([]byte, bool, error) {
	key := s.payloadKey(correlationKey)
	val, err := s.client.HGet(ctx, key, "p").Result()
	if errors.Is(err, redis.Nil) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}

	// Fire-and-forget TTL refresh to keep it hot (flushed entries only).
	go func() {
		bgCtx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		defer cancel()
		ttlMs := s.activityWindow.Milliseconds()
		_ = s.extendTTLScript.Run(bgCtx, s.client, s.ttlScriptKeys(correlationKey),
			ttlMs, time.Now().UnixMilli()+ttlMs, correlationKey).Err()
	}()

	return []byte(val), true, nil
}

// ZRangeWithScores fetches the oldest scores in a dirty set for pre-eviction checks.
func (s *Shield) ZRangeWithScores(ctx context.Context, band int, start, stop int64) ([]redis.Z, error) {
	return s.client.ZRangeWithScores(ctx, s.dirtyKeyForBand(band), start, stop).Result()
}

// SInter performs a safe SET intersection within a single band (Cluster-safe).
func (s *Shield) SInter(ctx context.Context, keys ...string) ([]string, error) {
	return s.client.SInter(ctx, keys...).Result()
}

// ZScore fetches the score of a member in a range index.
func (s *Shield) ZScore(ctx context.Context, key, member string) (float64, error) {
	return s.client.ZScore(ctx, key, member).Result()
}

// IndexKey returns the equality SET key for a field/value pair in a specific band.
func IndexKey(namespace string, band int, field, value string) string {
	return fmt.Sprintf("sl:%s:idx:{%d}:%s:%s", namespace, band, field, value)
}

// RangeIndexKey returns the range ZSET key for a field in a specific band.
func RangeIndexKey(namespace string, band int, field string) string {
	return fmt.Sprintf("sl:%s:ridx:{%d}:%s", namespace, band, field)
}

// DrainBand reads up to maxBatch dirty keys and returns their payloads as
// FlushRecords ready for BulkWrite assembly. It has no side effects.
//
// Two-phase commit contract:
//   - Every dirty key is returned WITHOUT being removed from the dirty set.
//     The caller MUST call CommitKeys after a confirmed successful BulkWrite,
//     and MoveToDeadLetter for permanently failed keys. Keys that fail with a
//     transient error require no action — they remain in the dirty set and
//     are retried on the next flush cycle.
//   - A key whose payload hash is gone is returned with a nil Payload.
//     Unflushed payloads are persistent, so this indicates data loss
//     (eviction, FLUSHDB, manual deletion); the caller must surface it
//     rather than drop it silently.
//
// This design ensures that a BulkWrite failure (including unique-ID collision
// during DrainAndClose) never causes silent record loss.
func (s *Shield) DrainBand(ctx context.Context, band, maxBatch int) ([]FlushRecord, error) {
	dirtyKey := s.dirtyKeyForBand(band)

	members, err := s.client.ZRangeByScoreWithScores(ctx, dirtyKey, &redis.ZRangeBy{
		Min: scoreNegInf, Max: scorePosInf, Offset: 0, Count: int64(maxBatch),
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("sluice/shield: zrangebyscore band %d: %w", band, err)
	}
	if len(members) == 0 {
		return nil, nil
	}

	corrKeys := make([]string, len(members))
	hashKeys := make([]string, len(members))
	for i, m := range members {
		corrKeys[i] = m.Member.(string)
		hashKeys[i] = s.payloadKey(corrKeys[i])
	}

	// Pipeline all HMGET calls. NOTE: this is "one network round-trip" only
	// under cluster-mode-disabled. Under CME, if hashKeys for this band span
	// multiple shards — they won't, since payloadKey now shares this band's
	// hash tag, so every key here is guaranteed on ONE shard — a cluster-aware
	// client would otherwise silently split this into N per-shard pipelines.
	// Keeping payloadKey band-tagged is what preserves the single-round-trip
	// property this comment originally assumed.
	pipe := s.client.Pipeline()
	cmds := make([]*redis.SliceCmd, len(hashKeys))
	for i, hk := range hashKeys {
		cmds[i] = pipe.HMGet(ctx, hk, "p", "ts", "v")
	}
	if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
		return nil, fmt.Errorf("sluice/shield: pipeline hmget band %d: %w", band, err)
	}

	// Pure parsing. No side effects.
	return buildFlushRecords(members, cmds, corrKeys), nil
}

// buildFlushRecords parses pipelined HMGET results into FlushRecords.
// If a payload is missing (expired or evicted), it returns a FlushRecord
// with a nil Payload so the engine can route it to the DLQ.
func buildFlushRecords(members []redis.Z, cmds []*redis.SliceCmd, corrKeys []string) []FlushRecord {
	records := make([]FlushRecord, 0, len(members))

	for i, cmd := range cmds {
		vals, cmdErr := cmd.Result()

		var payload []byte
		var ts int64

		// 1. Extract Payload
		if cmdErr == nil && len(vals) > 0 && vals[0] != nil {
			if pStr, ok := vals[0].(string); ok && pStr != "" {
				payload = []byte(pStr)
			}
		}

		// 2. Extract Timestamp
		if cmdErr == nil && len(vals) > 1 && vals[1] != nil {
			if tsStr, ok := vals[1].(string); ok && tsStr != "" {
				if f, perr := strconv.ParseFloat(tsStr, 64); perr == nil {
					ts = int64(f)
				}
			}
		}

		// Fallback to ZSET score if HGET "ts" is missing
		if ts == 0 {
			ts = int64(members[i].Score)
		}

		// 3. Extract write sequence ("" for pre-sequencing entries).
		var seq string
		if cmdErr == nil && len(vals) > 2 && vals[2] != nil {
			seq, _ = vals[2].(string)
		}

		records = append(records, FlushRecord{
			CorrelationKey: corrKeys[i],
			Payload:        payload, // nil if missing/expired
			ReceivedAt:     time.Now(),
			JournalTS:      ts,
			Seq:            seq,
		})
	}

	return records
}

// CommitKeys removes successfully persisted correlation keys from the dirty
// sorted set. Must be called by the engine after a BulkWrite that confirmed
// every key in the list was written (or upserted) successfully.
//
// Calling this for keys that were never in the dirty set is a no-op.
func (s *Shield) CommitKeys(ctx context.Context, band int, corrKeys []string) error {
	if len(corrKeys) == 0 {
		return nil
	}
	members := make([]interface{}, len(corrKeys))
	for i, k := range corrKeys {
		members[i] = k
	}
	if err := s.client.ZRem(ctx, s.dirtyKeyForBand(band), members...).Err(); err != nil {
		return fmt.Errorf("sluice/shield: commit keys band %d: %w", band, err)
	}
	return nil
}

// MoveToDeadLetter moves permanently failed keys out of the dirty sorted set
// and into the dead-letter sorted set for this band. The payload hash is
// preserved with an extended TTL (dlqTTL) and annotated with the failure
// reason, so records can be inspected and replayed without data loss.
//
// Use this for non-retryable sink errors — primarily unique-index violations
// (ErrCodeDuplicateKey / MongoDB code 11000). Calling this for transient errors
// would incorrectly suppress legitimate retries.
//
// Dead-letter key: sl:{namespace}:dlq:{band}   (band is also the hash tag)
// Payload key:     sl:{namespace}:payload:{band}:corrKey   (TTL extended to dlqTTL)
func (s *Shield) MoveToDeadLetter(ctx context.Context, band int, corrKeys []string, reason string) error {
	if len(corrKeys) == 0 {
		return nil
	}

	now := float64(time.Now().UnixMilli())
	dirtyKey := s.dirtyKeyForBand(band)
	dlqKey := s.dlqKey(band)

	// NOTE: this pipeline mixes keys tagged {band} (dirtyKey, dlqKey, and
	// every payloadKey(ck) below, since payloadKey now embeds BandFor(ck))
	// with plain pipelined commands rather than a single atomic script.
	// That's fine for a pipeline (each command executes independently;
	// pipelining is not the same atomicity guarantee as the Lua script),
	// but it does mean every key referenced here — dirty set, DLQ set, and
	// every payload hash — must belong to the SAME band as the caller
	// passed in. Since payloadKey() derives its tag from BandFor(ck)
	// internally, this only holds if every ck in corrKeys actually belongs
	// to `band` — i.e. the caller (engine.go) must never mix correlation
	// keys from different bands into one MoveToDeadLetter call. Looking at
	// engine.go's flushBand, this holds today (each call is scoped to one
	// band's flush cycle) — flagging the invariant so it isn't broken by a
	// future refactor.
	pipe := s.client.Pipeline()

	for _, ck := range corrKeys {
		// Enqueue in dead-letter sorted set (score = failure timestamp).
		pipe.ZAdd(ctx, dlqKey, redis.Z{Score: now, Member: ck})
		// Annotate the payload hash with failure metadata.
		pipe.HSet(ctx, s.payloadKey(ck),
			"dlq_reason", reason,
			"dlq_at", fmt.Sprintf("%.0f", now),
		)
		// Extend payload hash TTL so it survives for the full DLQ inspection window.
		pipe.Expire(ctx, s.payloadKey(ck), s.dlqTTL)
	}

	// Remove from dirty sorted set — these will not be retried via normal flush.
	members := make([]interface{}, len(corrKeys))
	for i, k := range corrKeys {
		members[i] = k
	}
	pipe.ZRem(ctx, dirtyKey, members...)

	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("sluice/shield: move to dead-letter band %d: %w", band, err)
	}
	return nil
}

// DirtyQueueDepth returns the number of keys currently queued for a band.
func (s *Shield) DirtyQueueDepth(ctx context.Context, band int) (int64, error) {
	return s.client.ZCard(ctx, s.dirtyKeyForBand(band)).Result()
}

// DeadLetterDepth returns the number of keys currently in the dead-letter
// set for a band. A non-zero value indicates records that require investigation.
func (s *Shield) DeadLetterDepth(ctx context.Context, band int) (int64, error) {
	return s.client.ZCard(ctx, s.dlqKey(band)).Result()
}

// DrainDLQ reads up to maxBatch dead-letter keys for a band and returns their
// payloads as FlushRecords. Mirrors DrainBand but operates on the DLQ sorted
// set instead of the dirty set.
//
// Keys whose payload hash has expired are removed from the DLQ immediately.
// Valid keys are returned WITHOUT being removed — the caller must call
// CommitDLQKeys after successful processing.
func (s *Shield) DrainDLQ(ctx context.Context, band, maxBatch int) ([]FlushRecord, error) {
	dlqKey := s.dlqKey(band)

	// Score ≤ now: keys whose backoff has elapsed (or were never deferred).
	nowMs := fmt.Sprintf("%f", float64(time.Now().UnixMilli()))
	members, err := s.client.ZRangeByScoreWithScores(ctx, dlqKey, &redis.ZRangeBy{
		Min: scoreNegInf, Max: nowMs, Offset: 0, Count: int64(maxBatch),
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("sluice/shield: zrangebyscore dlq band %d: %w", band, err)
	}
	if len(members) == 0 {
		return nil, nil
	}

	corrKeys := make([]string, len(members))
	hashKeys := make([]string, len(members))
	for i, m := range members {
		corrKeys[i] = m.Member.(string)
		hashKeys[i] = s.payloadKey(corrKeys[i])
	}

	pipe := s.client.Pipeline()
	cmds := make([]*redis.SliceCmd, len(hashKeys))
	for i, hk := range hashKeys {
		cmds[i] = pipe.HMGet(ctx, hk, "p", "ts", "dlq_attempts")
	}
	if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
		return nil, fmt.Errorf("sluice/shield: pipeline hmget dlq band %d: %w", band, err)
	}

	return s.drainDLQAction(ctx, members, cmds, corrKeys, dlqKey)
}

func (s *Shield) drainDLQAction(ctx context.Context, members []redis.Z, cmds []*redis.SliceCmd, corrKeys []string, dlqKey string) ([]FlushRecord, error) {
	records := make([]FlushRecord, 0, len(members))
	expired := make([]interface{}, 0)

	for i, cmd := range cmds {
		vals, cmdErr := cmd.Result()
		if cmdErr != nil || vals[0] == nil {
			expired = append(expired, corrKeys[i])
			continue
		}
		payload, ok := vals[0].(string)
		if !ok || payload == "" {
			expired = append(expired, corrKeys[i])
			continue
		}

		var ts int64
		if len(vals) > 1 {
			if tsStr, ok := vals[1].(string); ok && tsStr != "" {
				if f, perr := strconv.ParseFloat(tsStr, 64); perr == nil {
					ts = int64(f)
				}
			}
		}

		var attempts int
		if len(vals) > 2 {
			if aStr, ok := vals[2].(string); ok && aStr != "" {
				if a, perr := strconv.Atoi(aStr); perr == nil {
					attempts = a
				}
			}
		}

		records = append(records, FlushRecord{
			CorrelationKey: corrKeys[i],
			Payload:        []byte(payload),
			ReceivedAt:     time.Now(),
			JournalTS:      ts,
			DLQAttempts:    attempts,
		})
	}

	if len(expired) > 0 {
		_ = s.client.ZRem(ctx, dlqKey, expired...).Err()
	}

	return records, nil
}

// DeferDLQKeys updates the score of failed DLQ keys to a future timestamp
// (next eligible retry time) and increments their attempt counter in the
// payload hash. This is the per-key backoff mechanism.
func (s *Shield) DeferDLQKeys(ctx context.Context, band int, keys []string, attempts []int, retryAt []float64) error {
	if len(keys) == 0 {
		return nil
	}
	dlqKey := s.dlqKey(band)
	pipe := s.client.Pipeline()
	for i, k := range keys {
		pipe.ZAddXX(ctx, dlqKey, redis.Z{Score: retryAt[i], Member: k})
		pipe.HSet(ctx, s.payloadKey(k), "dlq_attempts", attempts[i])
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("sluice/shield: defer dlq keys band %d: %w", band, err)
	}
	return nil
}

// CommitDLQKeys removes processed correlation keys from the dead-letter sorted
// set and deletes their payload hashes. Call after successfully handling DLQ
// records (ignore, upsert, or reinsert).
func (s *Shield) CommitDLQKeys(ctx context.Context, band int, corrKeys []string) error {
	if len(corrKeys) == 0 {
		return nil
	}

	dlqKey := s.dlqKey(band)
	pipe := s.client.Pipeline()

	members := make([]interface{}, len(corrKeys))
	for i, k := range corrKeys {
		members[i] = k
		pipe.Del(ctx, s.payloadKey(k))
	}
	pipe.ZRem(ctx, dlqKey, members...)

	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("sluice/shield: commit dlq keys band %d: %w", band, err)
	}
	return nil
}

// ParkDLQKeys moves parked keys (exceeded MaxDLQAttempts) from the DLQ sorted
// set into a dedicated parked set, preserving their payloads. Unlike
// CommitDLQKeys, this does NOT delete payloads — they remain inspectable.
// Payloads are persisted (TTL removed) so they survive indefinitely.
func (s *Shield) ParkDLQKeys(ctx context.Context, band int, corrKeys []string) error {
	if len(corrKeys) == 0 {
		return nil
	}
	dlqKey := s.dlqKey(band)
	parkedKey := fmt.Sprintf("sl:%s:parked:{%d}", s.namespace, band)
	now := float64(time.Now().UnixMilli())

	pipe := s.client.Pipeline()
	members := make([]interface{}, len(corrKeys))
	for i, k := range corrKeys {
		members[i] = k
		pipe.ZAdd(ctx, parkedKey, redis.Z{Score: now, Member: k})
		pipe.Persist(ctx, s.payloadKey(k))
	}
	pipe.ZRem(ctx, dlqKey, members...)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("sluice/shield: park dlq keys band %d: %w", band, err)
	}
	return nil
}

// ParkedDepth returns the number of parked keys for a band.
func (s *Shield) ParkedDepth(ctx context.Context, band int) (int64, error) {
	parkedKey := fmt.Sprintf("sl:%s:parked:{%d}", s.namespace, band)
	return s.client.ZCard(ctx, parkedKey).Result()
}

// DrainParked removes and returns up to limit parked keys from a band,
// deleting their payloads. Use for manual remediation or garbage collection.
func (s *Shield) DrainParked(ctx context.Context, band int, limit int64) ([]FlushRecord, error) {
	parkedKey := fmt.Sprintf("sl:%s:parked:{%d}", s.namespace, band)

	members, err := s.client.ZRangeByScore(ctx, parkedKey, &redis.ZRangeBy{
		Min:   scoreNegInf,
		Max:   scorePosInf,
		Count: limit,
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("sluice/shield: drain parked band %d: %w", band, err)
	}
	if len(members) == 0 {
		return nil, nil
	}

	pipe := s.client.Pipeline()
	payloadCmds := make([]*redis.MapStringStringCmd, len(members))
	for i, k := range members {
		payloadCmds[i] = pipe.HGetAll(ctx, s.payloadKey(k))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("sluice/shield: drain parked payloads band %d: %w", band, err)
	}

	records := make([]FlushRecord, 0, len(members))
	for i, k := range members {
		m := payloadCmds[i].Val()
		records = append(records, FlushRecord{
			CorrelationKey: k,
			Payload:        []byte(m["p"]),
		})
	}

	cleanPipe := s.client.Pipeline()
	zremMembers := make([]interface{}, len(members))
	for i, k := range members {
		zremMembers[i] = k
		cleanPipe.Del(ctx, s.payloadKey(k))
	}
	cleanPipe.ZRem(ctx, parkedKey, zremMembers...)
	if _, err := cleanPipe.Exec(ctx); err != nil {
		return records, fmt.Errorf("sluice/shield: drain parked cleanup band %d: %w", band, err)
	}

	return records, nil
}

// ParkedKey returns the parked sorted-set key for a band.
func ParkedKey(namespace string, band int) string {
	return fmt.Sprintf("sl:%s:parked:{%d}", namespace, band)
}

// GetAdaptiveBatchSize reads the shared adaptive batch size from Redis.
// Returns 0 if the key does not exist.
func (s *Shield) GetAdaptiveBatchSize(ctx context.Context) (int, error) {
	key := fmt.Sprintf("sl:%s:adaptive_batch", s.namespace)
	val, err := s.client.Get(ctx, key).Int()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("sluice/shield: get adaptive batch size: %w", err)
	}
	return val, nil
}

// SetAdaptiveBatchSize writes the shared adaptive batch size to Redis.
// The key expires after 10 minutes so a stale value from a slow-sink episode
// does not permanently pin every new pod at the minimum batch size.
func (s *Shield) SetAdaptiveBatchSize(ctx context.Context, size int) error {
	key := fmt.Sprintf("sl:%s:adaptive_batch", s.namespace)
	if err := s.client.Set(ctx, key, size, 10*time.Minute).Err(); err != nil {
		return fmt.Errorf("sluice/shield: set adaptive batch size: %w", err)
	}
	return nil
}

// BandCount returns the number of bands configured for this Shield instance.
func (s *Shield) BandCount() int { return s.bandCount }

// Namespace returns the namespace configured for this Shield instance.
func (s *Shield) Namespace() string { return s.namespace }

func (s *Shield) Client() redis.UniversalClient { return s.client }

// BandForKey returns the band index for correlationKey using FNV-32a.
// Exported at package level so callers that need to predict where a key lands
// — chiefly tests building expected key names — hash it exactly the way the
// Shield does instead of reimplementing it.
func BandForKey(correlationKey string, bandCount int) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(correlationKey))
	return int(h.Sum32() % uint32(bandCount))
}

// BandFor returns the band index for the given correlation key using FNV-32a.
func (s *Shield) BandFor(correlationKey string) int {
	return BandForKey(correlationKey, s.bandCount)
}

func (s *Shield) Close() error { return s.client.Close() }

// ── Write batcher ─────────────────────────────────────────────────────────────

// EnableBatching configures the shield for batched pipeline writes.
// Must be called before StartBatcher. batchSize is the max entries per pipeline
// flush; batchWindow is the max time before a partial buffer is flushed.
func (s *Shield) EnableBatching(batchSize int, batchWindow time.Duration) {
	if batchSize <= 0 {
		batchSize = 200
	}
	if batchWindow <= 0 {
		batchWindow = 5 * time.Millisecond
	}
	s.batchSize = batchSize
	s.batchWin = batchWindow
	// Channel capacity = 4x batch size to absorb bursts without blocking callers.
	s.batchCh = make(chan writeEntry, batchSize*4)
	s.stopBatch = make(chan struct{})
}

// EnableBroadcast configures the shield to emit L1 broadcast messages
// on every write. Must be called before StartBatcher (if batching is used).
//
// When batching is enabled, the XADD rides the same pipeline as the
// journal EVALSHA — zero additional round-trips on the hot path.
// When batching is disabled, the XADD is pipelined alongside the
// journal write in a single round-trip.
func (s *Shield) EnableBroadcast(cfg BroadcastConfig) {
	if cfg.MaxLen <= 0 {
		cfg.MaxLen = 200_000
	}
	s.broadcastEnabled = true
	s.broadcastMode = cfg.Mode
	s.broadcastMaxLen = cfg.MaxLen
}

// BroadcastKey returns the L1 broadcast stream key for a namespace.
// Pattern: sl:<namespace>:bcast
//
// CLUSTER NOTE: intentionally NO {band} hash tag. The stream is a single
// key on a single slot. Its load is write-rate only (one XADD per write),
// not read-rate. Per-band streams (sl:<ns>:bcast:{<band>}) are reserved
// as a config option if stream-shard load ever matters (RFC §11.1).
func BroadcastKey(namespace string) string {
	return fmt.Sprintf("sl:%s:bcast", namespace)
}

func (s *Shield) broadcastKey() string {
	return BroadcastKey(s.namespace)
}

// enqueueBroadcast adds an XADD command to the given pipeline.
// Used by flushBatch (batched path) and Write (non-batched path).
//
// In BroadcastPayload mode, the full payload is included so subscribers
// can Put directly into L1 without refetching. In BroadcastInvalidation
// mode, only crn/band/ts/kind are sent (~40B), and subscribers refetch.
func (s *Shield) enqueueBroadcast(ctx context.Context, pipe redis.Pipeliner, correlationKey string, ts int64, kind broadcastKind, payload []byte) {
	if !s.broadcastEnabled {
		return
	}

	// DIAGNOSTIC: Log the exact stream key the broadcaster is using
	slog.Debug("ENQUEUE-BROADCAST", "stream", s.broadcastKey(), "crn", correlationKey, "ts", ts)

	// Build field/value pairs for the stream entry.
	// go-redis XAddArgs.Values accepts []interface{} as alternating k/v pairs.
	values := []interface{}{
		"crn", correlationKey,
		"band", s.BandFor(correlationKey),
		"ts", ts,
		"kind", string(kind),
	}
	if s.broadcastMode == BroadcastPayload {
		values = append(values, "payload", payload)
	}

	pipe.XAdd(ctx, &redis.XAddArgs{
		Stream: s.broadcastKey(),
		MaxLen: s.broadcastMaxLen,
		Approx: true, // MAXLEN ~ N (approximate trimming)
		Values: values,
	})
}

// XAddBroadcast appends a single broadcast message to the L1 stream.
// Used by code paths that cannot pipeline (e.g., WriteDedup after
// checking the dedup result). Returns nil if broadcasting is disabled.
func (s *Shield) XAddBroadcast(ctx context.Context, correlationKey string, ts int64, kind broadcastKind, payload []byte) error {
	if !s.broadcastEnabled {
		return nil
	}
	pipe := s.client.Pipeline()
	s.enqueueBroadcast(ctx, pipe, correlationKey, ts, kind, payload)
	_, err := pipe.Exec(ctx)
	return err
}

// SetVolumeSignaler sets the callback invoked after each batch flush to trigger
// volume-based drain. Must be called before StartBatcher.
func (s *Shield) SetVolumeSignaler(fn VolumeSignaler) {
	s.volumeSignaler = fn
}

// StartBatcher launches the background goroutine that consumes from the write
// channel and flushes entries to Redis via pipeline. No-op if batching is not
// enabled.
//
// The batcher runs until StopBatcher, not until ctx is cancelled: writers
// block waiting for their batch's result, so a batcher that quietly exited
// on cancellation would strand them. ctx only contributes values; each
// batch runs under its own timeout.
func (s *Shield) StartBatcher(ctx context.Context) {
	if s.batchCh == nil {
		return
	}
	s.batchMu.Lock()
	defer s.batchMu.Unlock()
	if s.batchRunning {
		return
	}
	s.batchCtx = context.WithoutCancel(ctx)
	s.batchRunning = true
	s.batchWg.Add(1)
	go s.runBatcher()
}

// StopBatcher stops accepting batched writes, drains and flushes every
// entry already queued (delivering each writer its result), and waits for
// the batcher to exit. Writes issued afterwards go straight to Redis.
// Safe to call more than once. No-op if batching is not enabled.
func (s *Shield) StopBatcher() {
	if s.stopBatch == nil {
		return
	}
	s.stopOnce.Do(func() {
		// Holding the write lock waits out any sender mid-handoff, so after
		// this no entry can reach batchCh behind the final drain.
		s.batchMu.Lock()
		s.batchRunning = false
		s.batchMu.Unlock()
		close(s.stopBatch)
	})
	s.batchWg.Wait()
}

func (s *Shield) runBatcher() {
	defer s.batchWg.Done()
	buf := make([]writeEntry, 0, s.batchSize)
	ticker := time.NewTicker(s.batchWin)
	defer ticker.Stop()

	flush := func() {
		if len(buf) == 0 {
			return
		}
		// Copy before reset: buf[:0] reuses the underlying array, so any
		// future async use of flushBatch would race against the next append.
		// A copy makes the hand-off safe regardless of how flushBatch evolves.
		ready := make([]writeEntry, len(buf))
		copy(ready, buf)
		buf = buf[:0]
		s.flushBatch(ready)
	}

	for {
		select {
		case entry := <-s.batchCh:
			buf = append(buf, entry)
			if len(buf) >= s.batchSize {
				flush()
				ticker.Reset(s.batchWin)
			}
		case <-ticker.C:
			flush()
		case <-s.stopBatch:
			// Drain any remaining entries in the channel.
			for {
				select {
				case entry := <-s.batchCh:
					buf = append(buf, entry)
					if len(buf) >= s.batchSize {
						flush()
					}
				default:
					flush()
					return
				}
			}
		}
	}
}

// RefreshHotTTL extends the ActivityWindow TTL on flushed hot correlation_keys,
// so active users remain in the fast-path journal for subsequent Read() calls.
// Extend-only and flushed-only: an unflushed (persistent) payload never gains
// a TTL here, and a longer TTL is never shortened.
func (s *Shield) RefreshHotTTL(ctx context.Context, band int, corrKeys []string) error {
	if len(corrKeys) == 0 {
		return nil
	}
	ttlMs := s.activityWindow.Milliseconds()
	expireAt := time.Now().UnixMilli() + ttlMs
	keys := make([][]string, len(corrKeys))
	args := make([][]interface{}, len(corrKeys))
	for i, ck := range corrKeys {
		keys[i] = s.ttlScriptKeys(ck)
		args[i] = []interface{}{ttlMs, expireAt, ck}
	}
	_, err := s.evalShaPipelined(ctx, s.extendTTLScript, keys, args)
	return err
}

// ttlScriptKeys returns KEYS for extendTTLLua: the payload hash, the band's
// index expiry queue, and the key's idxv hash — all in the same {band} slot.
func (s *Shield) ttlScriptKeys(ck string) []string {
	band := s.BandFor(ck)
	return []string{
		PayloadKey(s.namespace, band, ck),
		IndexExpiryKey(s.namespace, band),
		IndexValuesKey(s.namespace, band, ck),
	}
}

// FlushedKey identifies one successfully flushed payload version.
type FlushedKey struct {
	CorrelationKey string
	Seq            string        // write sequence of the flushed version (FlushRecord.Seq)
	TTL            time.Duration // post-flush TTL to apply; <= 0 commits without one
}

// CommitFlushed commits successfully flushed keys of one band in a single
// pipeline. Each key is committed atomically — removed from the dirty set
// and given its post-flush TTL — only if its payload is still the flushed
// version (same Seq). A key whose payload changed while the batch was in
// flight is left dirty and persistent, so the newer write is flushed on the
// next cycle rather than lost.
//
// Returns the keys that were skipped because they changed. Every key must
// belong to band (all script keys share its {band} slot).
func (s *Shield) CommitFlushed(ctx context.Context, band int, items []FlushedKey) (changed []string, err error) {
	if len(items) == 0 {
		return nil, nil
	}
	now := time.Now().UnixMilli()
	dirtyKey := s.dirtyKeyForBand(band)
	expKey := IndexExpiryKey(s.namespace, band)
	keys := make([][]string, len(items))
	args := make([][]interface{}, len(items))
	for i, it := range items {
		ttlMs := it.TTL.Milliseconds()
		keys[i] = []string{
			dirtyKey,
			PayloadKey(s.namespace, band, it.CorrelationKey),
			expKey,
			IndexValuesKey(s.namespace, band, it.CorrelationKey),
		}
		args[i] = []interface{}{it.CorrelationKey, it.Seq, ttlMs, now + ttlMs}
	}

	cmds, err := s.evalShaPipelined(ctx, s.commitScript, keys, args)
	if err != nil {
		return nil, fmt.Errorf("sluice/shield: commit flushed band %d: %w", band, err)
	}
	for i, cmd := range cmds {
		if n, _ := cmd.Int(); n == 0 {
			changed = append(changed, items[i].CorrelationKey)
		}
	}
	return changed, nil
}

// HasPendingVersion reports whether Redis holds a version of correlationKey
// that may still be written to the datastore later: one awaiting flush
// (dirty set) or one dead-lettered (a DLQ Upsert/ReInsert replay would write
// it). Degraded mode uses this to refuse a direct datastore write that such
// an older version could later overwrite.
//
// Both reads are allowed when Redis rejects writes under noeviction OOM, the
// most common reason degraded mode is entered. An error means pending
// versions cannot be ruled out.
func (s *Shield) HasPendingVersion(ctx context.Context, correlationKey string) (bool, error) {
	band := s.BandFor(correlationKey)
	pipe := s.client.Pipeline()
	dirty := pipe.ZScore(ctx, s.dirtyKeyForBand(band), correlationKey)
	dlq := pipe.ZScore(ctx, s.dlqKey(band), correlationKey)
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return false, err
	}
	for _, cmd := range []*redis.FloatCmd{dirty, dlq} {
		switch err := cmd.Err(); {
		case err == nil:
			return true, nil
		case !errors.Is(err, redis.Nil):
			return false, err
		}
	}
	return false, nil
}

// VersionedKey is a correlation key paired with the write sequence it had
// when drained (FlushRecord.Seq).
type VersionedKey struct {
	CorrelationKey string
	Seq            string
}

// DeadLetterIfUnchanged moves keys of one band from the dirty set to the
// dead-letter set, annotated with reason — but only those whose payload is
// still the drained version. A key rewritten since it was drained failed on
// a superseded payload; it is left dirty so the new payload is retried.
//
// Returns the keys actually dead-lettered.
func (s *Shield) DeadLetterIfUnchanged(ctx context.Context, band int, items []VersionedKey, reason string) (moved []string, err error) {
	if len(items) == 0 {
		return nil, nil
	}
	now := time.Now().UnixMilli()
	dirtyKey := s.dirtyKeyForBand(band)
	dlqKey := s.dlqKey(band)
	keys := make([][]string, len(items))
	args := make([][]interface{}, len(items))
	for i, it := range items {
		keys[i] = []string{dirtyKey, dlqKey, PayloadKey(s.namespace, band, it.CorrelationKey)}
		args[i] = []interface{}{it.CorrelationKey, it.Seq, now, reason, s.dlqTTL.Milliseconds()}
	}

	cmds, err := s.evalShaPipelined(ctx, s.deadLetterScript, keys, args)
	if err != nil {
		return nil, fmt.Errorf("sluice/shield: dead-letter band %d: %w", band, err)
	}
	for i, cmd := range cmds {
		if n, _ := cmd.Int(); n == 1 {
			moved = append(moved, items[i].CorrelationKey)
		}
	}
	return moved, nil
}

// HotKeys reports, in one pipeline, which correlation keys have a live hot
// marker. The result is index-aligned with corrKeys.
func (s *Shield) HotKeys(ctx context.Context, corrKeys []string) ([]bool, error) {
	pipe := s.client.Pipeline()
	cmds := make([]*redis.IntCmd, len(corrKeys))
	for i, ck := range corrKeys {
		cmds[i] = pipe.Exists(ctx, s.hotMarkerKey(ck))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}
	hot := make([]bool, len(corrKeys))
	for i, cmd := range cmds {
		hot[i] = cmd.Val() > 0
	}
	return hot, nil
}

// RefreshHotMarkers resets the hot marker TTL for corrKeys in one pipeline.
func (s *Shield) RefreshHotMarkers(ctx context.Context, corrKeys []string, ttl time.Duration) error {
	if len(corrKeys) == 0 {
		return nil
	}
	pipe := s.client.Pipeline()
	for _, ck := range corrKeys {
		pipe.Set(ctx, s.hotMarkerKey(ck), "1", ttl)
	}
	_, err := pipe.Exec(ctx)
	return err
}

// evalShaPipelined runs script once per keys[i]/args[i] in a single pipeline
// via EVALSHA. If the script cache was flushed (e.g. a Redis restart) it
// reloads the script and retries once, so callers never see NOSCRIPT.
func (s *Shield) evalShaPipelined(ctx context.Context, script *redis.Script, keys [][]string, args [][]interface{}) ([]*redis.Cmd, error) {
	run := func() ([]*redis.Cmd, error) {
		pipe := s.client.Pipeline()
		cmds := make([]*redis.Cmd, len(keys))
		for i := range keys {
			cmds[i] = script.EvalSha(ctx, pipe, keys[i], args[i]...)
		}
		_, err := pipe.Exec(ctx)
		return cmds, err
	}

	cmds, err := run()
	if err != nil && redis.HasErrorPrefix(err, "NOSCRIPT") {
		if lerr := script.Load(ctx, s.client).Err(); lerr != nil {
			return cmds, lerr
		}
		cmds, err = run()
	}
	return cmds, err
}

// OldestDirtyScore returns the score (timestamp) of the oldest item in a band's
// dirty sorted set. Returns 0 if the set is empty. Used by the engine's
// backlog flusher to force a flush of entries that have waited too long.
func (s *Shield) OldestDirtyScore(ctx context.Context, band int) (float64, error) {
	res, err := s.client.ZRangeWithScores(ctx, s.dirtyKeyForBand(band), 0, 0).Result()
	if err != nil || len(res) == 0 {
		return 0, err
	}
	return res[0].Score, nil
}

// flushBatch writes one batch in a single pipeline (journal write + broadcast
// XADD per entry) and delivers each entry's own result to its writer. A
// failed entry is never dropped: its writer receives the error and sluice
// falls back to degraded mode or returns it to the caller.
func (s *Shield) flushBatch(entries []writeEntry) {
	ctx, cancel := context.WithTimeout(s.batchCtx, 10*time.Second)
	defer cancel()

	results, errs := s.pipelineWriteResults(ctx, entries)
	var failed int
	for i, e := range entries {
		if errs[i] != nil {
			failed++
		}
		if e.done != nil {
			e.done <- writeResult{result: results[i], err: errs[i]}
		}
	}
	if failed > 0 {
		slog.Error("sluice/shield: batched journal writes failed; errors returned to writers",
			"namespace", s.namespace, "batch_size", len(entries), "failed", failed, "err", firstErr(errs))
	}

	if s.volumeSignaler == nil {
		return
	}
	seen := make(map[int]bool, s.bandCount)
	var touchedBands []int
	for _, e := range entries {
		if b := s.BandFor(e.correlationKey); !seen[b] {
			seen[b] = true
			touchedBands = append(touchedBands, b)
		}
	}
	pipe := s.client.Pipeline()
	zcardCmds := make([]*redis.IntCmd, len(touchedBands))
	for i, b := range touchedBands {
		zcardCmds[i] = pipe.ZCard(ctx, s.dirtyKeyForBand(b))
	}
	_, _ = pipe.Exec(ctx) // best-effort: the time-based flush still drains the band
	for i, b := range touchedBands {
		if depth, err := zcardCmds[i].Result(); err == nil && int(depth) >= s.batchSize {
			s.volumeSignaler(b)
		}
	}
}

func firstErr(errs []error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// ── Key naming ────────────────────────────────────────────────────────────────
//
// CLUSTER HASH-TAG CONTRACT: payloadKey and dirtyKeyForBand MUST share a
// hash tag for a given band, since atomicWriteLua operates on both keys in
// one Lua script execution, which Redis Cluster requires to be single-slot.
// Redis Cluster hashes only the substring between the FIRST '{' and the
// following '}' in a key — see New()'s namespace validation, which rejects
// any namespace containing '{' or '}' to prevent it from hijacking this.

// The exported PayloadKey/DirtyKey/DLQKey functions below are the single
// source of truth for the on-wire key layout. Tests assert against real keys
// via these rather than hardcoding the format — hardcoded copies silently
// rotted when the {band} hash tags were introduced, so the assertions kept
// looking for keys that no longer existed and only failed on a timeout.

// PayloadKey returns the payload hash key for a correlation key in a band.
// Pattern: sl:<namespace>:payload:{<band>}:<correlationKey>
func PayloadKey(namespace string, band int, ck string) string {
	return fmt.Sprintf("sl:%s:payload:{%d}:%s", namespace, band, ck)
}

// DirtyKey returns the dirty sorted-set key for a band.
// Pattern: sl:<namespace>:dirty:{<band>}
func DirtyKey(namespace string, band int) string {
	return fmt.Sprintf("sl:%s:dirty:{%d}", namespace, band)
}

// DLQKey returns the dead-letter sorted-set key for a band.
// Pattern: sl:<namespace>:dlq:{<band>}
func DLQKey(namespace string, band int) string {
	return fmt.Sprintf("sl:%s:dlq:{%d}", namespace, band)
}

func (s *Shield) payloadKey(ck string) string {
	return PayloadKey(s.namespace, s.BandFor(ck), ck)
}

func (s *Shield) dirtyKey(ck string) string {
	return s.dirtyKeyForBand(s.BandFor(ck))
}

func (s *Shield) dirtyKeyForBand(band int) string {
	return DirtyKey(s.namespace, band)
}

// dlqKey returns the dead-letter sorted set key for a band.
func (s *Shield) dlqKey(band int) string {
	return DLQKey(s.namespace, band)
}

func applyDefaults(c *RedisConfig) {
	if c.Network == "" {
		c.Network = "tcp"
	}
	if c.DialTimeout == 0 {
		c.DialTimeout = 5 * time.Second
	}
	if c.ReadTimeout == 0 {
		c.ReadTimeout = 3 * time.Second
	}
	if c.WriteTimeout == 0 {
		c.WriteTimeout = 3 * time.Second
	}
	if c.PoolSize == 0 {
		c.PoolSize = 20
	}
}
