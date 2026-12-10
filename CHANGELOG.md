# Changelog

All notable changes to sluice will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.1.1] - 2026-12-10

A correctness and resilience release. Eight production issues found during load testing are fixed,
with zero acknowledged writes lost across all test runs. Tested against three builds (b316b17,
1446509, cd444054 → a5a755c) on a 6-node Valkey cluster with real MongoDB sinks, 16–40 pods, and
failure injection harnesses.

### Fixed
- **Livelock when sink acks after FlushTimeout (issue #1):** `AdaptiveBatch` is now always initialised — shrinking on timeout is unconditional (quarter, floor 100). Growth on fast flushes remains gated behind `WithAdaptiveBatch(true)`. This breaks the replay loop where an oversized batch times out every cycle. Committed records went from 0 to 17–23K in the slow-sink scenario.
- **Derived flush timeout too short (issue #1b):** A `FlushWindow` of 250ms derived a 1s timeout, causing spurious timeouts. A 10-second floor (`minFlushTimeout`) now applies when no explicit `WithFlushTimeout` is set.
- **MaxRetryAttempts deletes capped records (issue #2):** Transient-retry-capped keys are now dead-lettered with a 7-day DLQ TTL (`transient_retry_exhausted`) instead of being deleted. Capped keys remain in `transientKeys` so `subtractKeys` excludes them from `successKeys`, preventing `commitFlushed` from overwriting the DLQ TTL.
- **DLQ park = delete (issue #3):** `ParkDLQKeys` now moves keys to a dedicated `sl:{ns}:parked:{band}` sorted set and calls `PERSIST` on their payloads (removes TTL). Previously, parked keys were committed (deleted) or left with the DLQ TTL. `DLQResult` now reports a separate `Parked` count.
- **DLQMaxAttempts ignored without backoff (issue #4):** `deferFailedKeys` now persists the incremented attempt count even when `BackoffBase` is zero (defers with `retryAt = now`). Previously, the attempt counter was only written inside the backoff branch, so `rec.DLQAttempts` stayed 0 on every replay and the parking cap was never reached.
- **Idle backlog drains only on the ticker (issue #5):** Flush-start jitter (`rand.Int64N(FlushWindow)`) spreads the initial tick of each band's goroutine across the window. Combined with backlog-triggered flushes, idle backlogs now drain in ~20s instead of 390s.
- **Flush ticks align across pods (issue #6):** The same start jitter eliminates the thundering-herd flush storm when many pods start simultaneously. Duplicate factor dropped from 13.0x to 1.03x at 40 pods.
- **Shutdown drain bypasses the lock (issue #7):** `lockedFlush` now returns `ErrFlushLockHeld` during drain instead of falling back to a lockless flush. The drain loop retries with exponential backoff (50ms → 1s cap, with jitter). Duplicate factor dropped from 3.78x to 1.00x at 4 pods.
- **Lock released with expired flush context (issue #8):** Lock release now uses a fresh 2-second context instead of the (possibly expired) flush context. Release errors dropped from 45 to 0.
- **Shared adaptive batch stuck at minimum (new issue):** Seed from and write-back to the `sl:{ns}:adaptive_batch` key are now gated on `cfg.AdaptiveBatch`. The key also gets a 10-minute TTL so a stale value from a slow-sink episode does not permanently pin new pods at the floor.

### Added
- **Configurable flush timeout:** `WithFlushTimeout(d)` replaces the hard-coded `FlushWindow * 4` multiplier. Zero preserves the default (with the new 10s floor).
- **Per-band flush lock:** `WithFlushLock(true)` — advisory Redis lock so only one pod flushes a given band at a time.
- **Adaptive batch sizing:** `WithAdaptiveBatch(true)` — auto-tune batch size: quarter on timeout, grow 10% on fast flush. Shared across pods via a Redis key with 10-minute TTL.
- **Transient retry cap:** `WithMaxRetryAttempts(n)` dead-letters keys that fail `n` consecutive transient retries.
- **DLQ per-band locking:** `WithDLQLock(true)` — only one replica processes a band's DLQ per tick.
- **DLQ exponential backoff:** `WithDLQBackoff(base, max)` — per-key backoff on failed replays.
- **DLQ attempt cap:** `WithDLQMaxAttempts(n)` — park keys exceeding the cap; works standalone without backoff.
- **DLQ payload TTL:** `WithDLQTTL(d)` — configurable dead-letter payload retention (default 7 days).
- **Parked key management:** `ParkDLQKeys`, `ParkedDepth`, `DrainParked` for inspecting and remediating parked records.
- **Shared adaptive batch:** `GetAdaptiveBatchSize` / `SetAdaptiveBatchSize` on the shield, with a 10-minute TTL.
- **Structured drain result:** `DrainAndClose` returns `DrainResult{RecordsFlushed, RecordsDeadLettered, RecordsAbandoned, FinalError}`.
- **New metrics:** `RecordFlushTimeout`, `RecordFlushLockSkip`, `RecordTransientRetry`, `RecordOldestDirtyAge`, `RecordDLQParked`.
- **New tests:** `TestParkDLQKeys_PersistsPayloads`, `TestDrainParked_ReturnsRecordsAndCleansUp`, `TestFlushLock_Contention`, `TestAdaptiveBatchSize_SharedViaRedis`, `TestParkedDepth_EmptyBand`, `TestDLQProcessor_MixedDeferAndPark`, `TestDLQProcessor_MaxAttemptsWithoutBackoff`, `TestAdaptiveBatch_QuarterOnTimeout`, `TestAdaptiveBatch_GrowDisabled_ShrinkStaysAtMin`, `TestFlushTimeout_*`, `TestSubtractKeys_*`.

### Changed
- **`MetricsRecorder` interface:** Gains `RecordFlushTimeout`, `RecordFlushLockSkip`, `RecordTransientRetry`, `RecordOldestDirtyAge`, and `RecordDLQParked`. Add no-op stubs if you implement the interface yourself.
- **`DLQResult` struct:** Gains a `Parked` field. Parked keys are no longer counted in `Succeeded`.
- **`shield.New()` signature:** Takes a 6th parameter (`dlqTTL time.Duration`). Pass `0` for the default (7 days). Only affects direct callers outside the builder.
- **Adaptive batch quartering:** On timeout, the batch size is now divided by 4 (was halved). This converges faster to a sustainable size under sustained slow-sink conditions.

### Known issues
- **Item 9 (shared adaptive size):** The shared size helps only pods started after convergence. Pods starting simultaneously still time out once before converging.
- **Item 10:** `MetricsRecorder` cannot be implemented outside the module (all methods are on internal types).
- **Item 11:** A mixed v1.0.7 / v1.1.1 fleet leaks payloads that never expire. A repair sweep is needed after completing the rollout.
- **Item 14 (tests):** Six hard-coded `localhost:6379` addresses remain in test files. Five test files use `FLUSHDB`.

## [1.1.0] - 2026-10-12

### Fixed
- **`Many` Dropped During DLQ Replay**: `ProcessDLQ(ctx, sluice.DLQUpsert)` rebuilt each replayed write without `WriteModel.Many`, so a multi-document write came back from the dead-letter queue as a single-document write. The flag is now carried through both the `ProcessDLQ` contract wrapper and the DLQ processor's upsert batch. The impact on 1.0.9 depended on the sink:
  - `sink/docdb`: `UpdateOne` instead of `UpdateMany`. Only the first matching document was updated, the key was still committed out of the DLQ, and no error was reported.
  - `sink/postgres`: the raw SQL `Update` was treated as an upsert row and failed as a permanent error. The key stayed in the DLQ.
  - `sink/dynamodb`: a `Many` write that should be rejected was replayed as a single put.
  - `DLQIgnore` and `DLQReInsert` were not affected.
- **Recovery for 1.0.9 users**: If you ran `DLQUpsert` on 1.0.9 with a `Many` contract on DocumentDB/MongoDB, the documents after the first match were not updated. Re-emit those events, or re-apply the update, after upgrading.

### Added
- **DLQ `Many` Regression Tests**: `TestProcessDLQ_Upsert_PreservesMany` runs a `Many: true` contract through the real `ProcessDLQ` path against Redis and MongoDB and checks that every matching document is updated. `TestDLQReplay_ManyFlagPreserved` covers the model conversion and the sink's `UpdateMany` vs `UpdateOne` behaviour.

## [1.0.9] - 2026-10-12

> **Known issue:** `ProcessDLQ` with `DLQUpsert` drops `WriteModel.Many`. On DocumentDB/MongoDB this silently updates only the first matching document. Fixed in [1.1.0](#110---2026-10-12). Upgrade before replaying `Many` writes from the DLQ.

### Added
- **Multi-Document Writes (`WriteModel.Many`)** (RFP #23, `docs/issues/update-many-support.md`): A `WriteContract` can now return a write that touches every matching document or row, e.g. "mark all eligible campaigns for this user as fulfilled" from one conversion event. `Many` is threaded through the flush engine, degraded-mode `Write`, and `sink.WriteModel`. It defaults to `false`, so existing contracts keep single-document semantics unchanged.
  - `sink/docdb`: `Many: true` maps to `mongo.UpdateManyModel` (`UpdateMany` in degraded mode). `UpdateOne` and `UpdateMany` models can be mixed in one unordered `BulkWrite`, and per-model error attribution and classification are unchanged.
  - `sink/postgres`: `Many: true` runs a raw parameterised SQL statement via `pool.Exec`. `Update` carries the SQL string and `Filter` carries the `[]any` arguments (or `nil`). `Upsert` is ignored. A wrong `Update`/`Filter` type is a permanent `SinkError` for that key only. Execution errors are classified with the same SQLSTATE rules as upserts. `Many` statements run outside the multi-row `INSERT … ON CONFLICT`, not in a shared transaction, and before it.
  - `sink/dynamodb`: `Many: true` is rejected with a permanent `SinkError` (dead-lettered) in `BulkWrite`, and with an error in `Write`. Other models in the batch are unaffected.
- **`source.ReadModel.Options`**: Optional `*options.FindOptionsBuilder` on the read model. Not yet applied by `source/docdb.Read`.
- **MongoDB Driver Migration Notes**: `docs/issues/mongo-driver-v2.md` (RFP #22) documents the v1 → v2 migration.
- **`Many` Test Coverage**: Unit tests for each sink (`sink/{docdb,dynamodb,postgres}/*_update_many_test.go`) and integration suites under `tests/integration/{documentdb,dynamodb,postgres}/` covering mixed batches, rejection, degraded mode, and regression of `Many: false` behaviour.

### Changed
- **BREAKING — MongoDB Driver v2**: `sink/docdb` and `source/docdb` now depend on `go.mongodb.org/mongo-driver/v2` (v2.5.0) instead of `go.mongodb.org/mongo-driver` v1.15.0. A `bson.D` from v1 is a different type than one from v2, so contracts that build filters and updates must import `go.mongodb.org/mongo-driver/v2/bson`. `docdb.Sink.Client()` returns a v2 `*mongo.Client`, and `NewSourceWithClient` expects one.
- **BREAKING — `DocDBBulkReadModel.Options`**: Type changed from `*options.FindOptions` to the v2 `*options.FindOptionsBuilder`. Build it with `options.Find().SetSort(...).SetLimit(...)`.
- **BREAKING — Go 1.26**: `go.mod` now requires Go 1.26.0 (was 1.25.0). CI runs on Go 1.26.
- **Lint Toolchain**: CI installs the latest golangci-lint v2. Repeated literals in the Prometheus recorder, the shield's sorted-set score bounds, and the examples are now named constants. `goconst` is disabled for `_test.go` files.
- **Integration Test Modernization**: The LocalStack SQS client in the DocumentDB integration tests now uses service-specific `BaseEndpoint` instead of the deprecated global `EndpointResolverWithOptions`.

### Fixed
- **Unchecked Integration Test Results**: `TestWriteIdempotent_ExactlyOnce` now asserts that a write with a new idempotency key succeeds, and Kafka test connections check their `Close` errors.
- **`ReadOld` Deprecation Notice**: The doc comment no longer repeats its summary line, and `Deprecated:` is in its own paragraph so tooling (pkg.go.dev, `staticcheck`) recognises it.

## [1.0.8] - 2026-10-03

### Added
- **Set-Based Cache Pre-Warming (`ReadBulk`)**: Introduced `ReadBulkContract` and `IndexBulkContract` to collapse N+1 lookups into a single LTS query. All returned items are hydrated into the L2 journal and secondary indexes via Redis pipelines, and into the L1 cache when enabled.
- **Bulk Read Core Interfaces**: Added `source.BulkReadModel`, `source.BulkReadResult`, `ReadBulkContract`, and `IndexBulkContract` to the `source` and root `sluice` packages.
- **`ReadBulk` and `ReadBulkWithTTL` Methods**: Added to `Sluice` for set-based working-set hydration. `ReadBulk` returns `map[string][]byte`; `ReadBulkWithTTL` also returns the remaining journal TTL (ms) per key, falling back to `ActivityWindow` if the TTL pipeline fails. An empty result set returns empty maps without touching Redis.
- **Bulk Builder Options**: `WithReadBulkContract(fn)` and `WithIndexBulkContract(fn)`.
- **Adapter-Specific Bulk Execution Plans**:
  - `source/postgres`: `PostgresBulkReadModel` (`Query`, `Args`, `Projector func(pgx.Rows)`).
  - `source/docdb`: `DocDBBulkReadModel` (`Filter`, `*options.FindOptions` for Sort/Limit/Projection, `Projector func(*mongo.Cursor)`).
  - `source/dynamodb`: `DynamoBulkReadModel` (native `*dynamodb.QueryInput` for Partition Key targeting, `Projector` over item maps).
  - Each adapter validates its model type, a non-nil query/filter/`QueryInput`, and a non-nil `Projector`.
- **Shield Bulk Pipeline Methods**: Added `BulkHydrateJournal`, `BulkUpdateIndexes`, and `BulkGetTTL` to the internal `shield` package — one Redis round-trip each, regardless of result-set size.
- **Journal Hydration Primitive**: Added `shield.HydrateJournal` / `HydrateHotLoad` / `BulkHydrateJournal`, backed by a pre-loaded Lua script that seeds the journal with Source data **only on a journal miss** and never adds the key to the dirty set. An existing entry — pending flush, flushed, or dead-lettered — always wins and is returned to the caller, with an extend-only TTL bump. Hydrated entries live for `ActivityWindow`.
- **Unified Platform Architecture**: `Build()` requires only a namespace and Redis. Every other component is optional, and each operation validates its own dependencies at call time. The flush engine starts only when both `Sink` and `WriteContract` are configured.
- **Reader-Only and Pre-Warmer Topologies**: `Sink` and `WriteContract` are now optional, enabling stateless API-gateway pods and bulk pre-warmer jobs that share the journal written by full pods. `Write()`, `WriteIdempotent()`, and `ProcessDLQ()` return `ErrMissingWriteContract` / `ErrMissingSink` on such instances, and `DrainAndClose()` skips the engine drain and sink close.
- **Asynchronous Read-Through Hydration**: Cold reads (`Read`, `ReadOld`) return the Source payload immediately and hydrate L2, L1, and indexes in a background goroutine; `ReadFresh` hydrates L2 and indexes only. Hydration uses the journal-miss-only primitive, so it never overwrites a newer journal entry and never writes store data back to the sink. Indexes are updated only when the Source payload was written. Failures are reported via `RecordRedisOp` (`write_hydration`, `updateindexes_hydration`) and never surface on the read path.
- **Fire-and-Forget `HotLoad`**: `HotLoad` synchronously sets the hot marker and hydrates the payload, L1 cache, and indexes in the background, so login handlers are never blocked on a cold read. A `kind=seed` broadcast is emitted only when the payload is actually hydrated.
- **Read-Your-Writes for `ReadBulk`**: For keys already present in the journal, `ReadBulk` returns (and mirrors into L1) the journal payload rather than the Source payload, so a pending `Write()` is never masked by stale store data. The hydration timestamp is captured before the Source query and used as the L1 version.
- **Bulk Read Examples**: `examples/bulk_read/{documentdb,dynamodb,postgres}` demonstrate the "load all active campaigns for a user" pattern, followed by journal-served `Read()` and `Query()` over the bulk-loaded items.
- **Example Runner Targets**: `make list-examples`, `make run-example DIR=examples/<scenario>/<adapter>`, and `make run-examples`, each with local defaults for `MONGO_URI`, `DYNAMODB_ENDPOINT`, `POSTGRES_URI`, `REDIS_ADDR`, `REDIS_ADDRS`, and `REDIS_CLUSTER_MODE`.
- **Bulk Read Unit Tests**: `ReadBulk` coverage in `source/docdb`, `source/dynamodb`, and `source/postgres`.
- **Bulk Reader RFC**: `docs/issues/bulkreader.md` documents the design, contracts, and deployment topologies.
- **DynamoDB Hybrid Sink/Source Adapter**: Introduced first-class `dynamodb` adapter packages (`sink/dynamodb` and `source/dynamodb`) to position `sluice` as a velocity shield in front of AWS DynamoDB.
- **Cost & Capacity Optimization**: Leverages `sluice`'s Redis journal for key-level coalescing, flattening write burst curves. This enables predictable, low provisioned WCU baselines without relying on auto-scaling, on-demand pricing, or costly Global Secondary Indexes (GSIs).
- **Efficient Batching & Throttling Resilience**: `sink/dynamodb` utilizes `BatchWriteItem` with automatic 25-item chunking and built-in exponential backoff for `UnprocessedItems`, ensuring high-throughput ingestion without data loss or throttling failures.
- **Strongly Consistent Cold Reads**: `source/dynamodb` fulfills the CP (Consistent + Partition Tolerant) requirement for historical lookups by enforcing `ConsistentRead: true` on `GetItem` operations.
- **PostgreSQL Hybrid Sink/Source Adapter**: Introduced first-class `postgres` adapter packages (`sink/postgres` and `source/postgres`) to position `sluice` as a velocity shield and connection multiplexer in front of PostgreSQL.
- **Connection Multiplexing & Transaction Flattening**: `sink/postgres` utilizes `pgxpool` with strict connection bounds and executes multi-row `INSERT ... ON CONFLICT DO UPDATE` statements, eliminating per-row transaction overhead and preventing connection pool saturation.
- **Advanced Cold Read Projection**: `source/postgres` introduces the `QueryParams` + `Projector` pattern, allowing operators to define complex SQL queries (including JOINs and aggregations) and shape the result into the canonical JSON payload for the Redis journal, keeping `sluice` strictly datastore-agnostic.
- **Comprehensive Examples**: Every scenario now ships DocumentDB, DynamoDB, and PostgreSQL variants under `examples/<scenario>/<adapter>/`: `nudge`, `nudge_hot_reload`, `nudge_write_dual_read_hot`, `ticker_dlq`, `asynq_dlq`, `localjournal_pushpull` (including split `reader/` and `writer/` processes), and `bulk_read`.
- **Unit Test Suites**: Added full suites of unit tests for both `dynamodb` and `postgres` adapters utilizing their respective local containers (DynamoDB Local, PostgreSQL), validating chunking, degraded mode, strong consistency, and complex projections.
- **Local Testing Infrastructure**: Added `dynamodb-local` and `postgres` services to `docker-compose.yml` for seamless local integration testing alongside Redis/Valkey and MongoDB.
- **Generalized Datastore Philosophy**: Updated `README.md` and documentation to emphasize that `sluice` is a generalized velocity shield for *any* datastore, while providing specialized, first-class adapters for DocumentDB, DynamoDB, and PostgreSQL.
- **L1 Local Journal (Phase 1 & 2)**: Introduced a production-grade, sharded in-memory LRU cache (`localjournal` package) that sits in front of the Redis journal.
  - **Write-Through**: Same-pod `Read()` after `Write()` returns in sub-microseconds.
  - **Cross-Pod Convergence**: Redis Streams broadcast (`sl:{namespace}:bcast`) piggy-backed on the write pipeline ensures peer pods converge within milliseconds.
  - **Strict Version Gating**: Timestamp-based ordering prevents stale network replays from regressing local state.
  - **`ReadFresh()` Method**: A strong-consistency escape hatch that bypasses the L1 cache entirely, reading directly from the Redis journal (L2) and Source (L3).
- **Telemetry Additions**: New `MetricsRecorder` methods for L1 observability:
  - `RecordLocalCacheHit(namespace string)`
  - `RecordLocalCacheMiss(namespace string, reason MissReason)`
  - `RecordLocalSetSize(namespace string, size int)`
  - `RecordBroadcastLag(namespace string, lag time.Duration)`
- **`LocalCacheConfig` Builder Option**: Opt-in configuration for the L1 tier (`Mode`, `MaxEntries`, `LocalTTL`, `Broadcast`, `Retention`).
- **`ErrPayloadMissing`**: reported to the `OnFlush` callback for dirty keys whose payload is gone at flush time. Such keys are also logged at error level, counted via `RecordUnflushedExpiry`, and dead-lettered (`payload_missing_before_flush`) instead of being dropped.
- **Prometheus metrics export** (RFP #16, `docs/issues/prometheus.md`): `metrics/prometheus` implements the full `MetricsRecorder` with counters, gauges, and histograms named `sluice_<namespace>_<metric>`. `NewRecorder` registers on the default registry; `NewRecorderWithRegistry` and `Unregister` support isolated or multi-instance setups. Includes `sluice_{ns}_unflushed_expiry_total{band}` for data-loss alerting.
- **Grafana dashboard** (`dashboards/sluice-overview.json`): write path, flush engine (including flush error rate), hot/cold regime, L1 local journal (hit ratio, misses by reason, cache size, broadcast lag), DLQ and contract errors, and a durability row (unflushed loss, degraded writes, degraded refusals). The namespace variable is discovered from the metrics.
- **Reference alert rules** (`monitoring/prometheus/rules/sluice.rules.yml`): unflushed payload loss (critical), degraded writes refused, flush latency, dirty-queue backlog, L1 hit ratio, broadcast lag, DLQ inflow.
- **Local observability stack**: Prometheus (`:9090`, rules loaded) and Grafana (`:3000`, datasource and dashboard provisioned) in `docker-compose.yml`, scraping `host.docker.internal:2112`. `examples/nudge_prometheus` and `examples/nudge_write_dual_read_hot/documentdb` serve `/metrics` on `:2112` (overridable via `METRICS_ADDR`) and fail fast if the port is taken.
- **Gauge sampler**: a background sampler emits `RecordHotSetSize` (SCAN of hot markers, every 30s by default; `WithHotSetSampleInterval`) and `RecordLocalSetSize` (every 5s). Starts only when a non-noop `MetricsRecorder` is configured.

### Changed
- **BREAKING — `HotLoad` Signature**: Changed from `HotLoad(ctx, correlationKey) ([]byte, error)` to `HotLoad(ctx, correlationKey) error`. Callers needing the payload immediately should call `Read()` after `HotLoad()`. `HotLoad` now returns `ErrMissingSource` when no `Source` is configured and `ErrMissingReadContract` when no `ReadContract` is configured (previously `ErrMissingReadContract` for both).
- **BREAKING — `Source` Interface**: Extended with `ReadBulk(ctx, BulkReadModel) ([]BulkReadResult, error)`. Custom `Source` implementations must add this method.
- **BREAKING — `ErrMissingContract` Renamed**: Now `ErrMissingWriteContract`.
- **BREAKING — `Build()` Validation**: No longer fails when `WithSink()` or `WithWriteContract()` is omitted (`ErrMissingSink` / `ErrMissingWriteContract` are now returned at call time by write-path methods). The check that `WithReadContract()` requires `WithSource()` was also removed from `Build()`; a missing `Source` now surfaces when the read path is used.
- **DocumentDB Error Prefixes**: `sink/docdb` and `source/docdb` error messages now use the `sluice/documentdb:` / `documentdb:` prefixes. Package import paths are unchanged.
- **Examples Layout**: Examples reorganized from flat `examples/<scenario>_<adapter>/` directories into `examples/<scenario>/<adapter>/`, with DocumentDB examples under `documentdb/`.
- **All Examples Updated**: Updated all `nudge_hot_reload`, `nudge_write_dual_read_hot`, and `localjournal_pushpull` examples to reflect the new fire-and-forget `HotLoad` signature.
- **Integration Test Refactor**: DocumentDB integration tests now share a `buildRealTestSluice` helper and centralized constants, with deferred, logged cleanup.
- **AWS SDK Modernization**: Replaced deprecated global `EndpointResolverWithOptions` with service-specific `BaseEndpoint` configuration across all DynamoDB examples and tests to satisfy `staticcheck` linter rules.
- **Version Gate Relaxed**: L1 `Put()` version gate changed from strict `>` to `>=`. Same-millisecond writes now apply (last-writer-wins), fixing cross-pod convergence edge cases on fast hardware.
- **Namespace Sourcing**: L1 cache and broadcast subscriber now source the namespace directly from `shield.Namespace()` to prevent empty-string key collisions during builder construction.
- **Broadcast Stream Topology**: Broadcast stream key is now `sl:{namespace}:bcast` (single-slot design) rather than per-band, optimizing for write-rate-only load.
- **Breaking — `MetricsRecorder`** gains `RecordUnflushedExpiry(namespace, band string, count int)`. Custom recorders must implement it; any non-zero count is data loss and should alert.
- **`KeyTTL` semantics**: now the post-flush TTL for cold payloads (and the backlog-flush threshold), no longer a TTL on in-flight writes.
- Post-flush TTL and hot-marker refresh run as three pipelines per flush batch instead of per-key round-trips. The TTL is guarded by the flushed version's timestamp, so a newer write that lands mid-flush stays persistent until it is flushed.
- `shield.HotLoad` no longer sets a TTL on the (unflushed) payload; the flush applies `ActivityWindow` because the key is hot.
- **Local `sluice_redis` (docker-compose)**: now runs with `--maxmemory-policy noeviction` (was `allkeys-lru`, which could evict unflushed payloads and dirty entries) and `--appendonly yes --appendfsync everysec` on a dedicated `sluice-redis-main-data` volume, so a crash loses at most ~1s of unflushed writes. `redis-secured` also moved to `noeviction` (it already had AOF). In production, use a durable store for the journal (e.g. MemoryDB, or Redis with AOF and replicas) — ElastiCache alone does not persist unflushed writes across node loss.

### Deprecated
- **`ReadOld()`**: Superseded by the new tiered `Read()` method. Use `ReadFresh()` for strict consistency requirements.

### Fixed
- **Double L1 Instantiation**: Fixed a critical bug in `Build()` where `s.local` was instantiated twice, causing the broadcast subscriber to update an orphaned cache while `Read()` used an empty one.
- **Empty Namespace in L1 Wiring**: Fixed an issue where `localjournal.Config.Namespace` was empty due to builder field ordering.
- **Subscriber Shutdown Timeout**: Fixed `TestSubscriber_StartStop` failing due to a hardcoded 5-second `XREAD BLOCK` timeout. The subscriber now correctly respects the configured `BlockMS` (default 50ms) for fast, clean shutdowns.
- **Missing L2 Telemetry**: Restored the `RecordRedisOp` telemetry call for L2 fallback reads in `Read()`, fixing `TestL1_OffMode_BehavesLikeV107`.
- **Integration Test Isolation**: Fixed `TestPushPull_EndToEnd_TwoPods` and `TestHotLoad_EmitsSeedBroadcast` to properly isolate MongoDB databases while sharing the Redis broadcast stream namespace.
- **Test Dummy Removal**: Replaced dummy sinks/sources in integration tests with real `docdb.Sink`/`docdb.Source` to ensure production code paths are exercised.
- **Lazy TTL Refresh Never Firing**: `Read()` gated its 20%-of-`ActivityWindow` refresh on an internal `hotAwareFlush` flag and `activityWindow` field that were never assigned, so L2 hits never refreshed the payload TTL. It now uses the configured `HotAwareFlush` and `ActivityWindow`.
- **Cold-Read Fallback Not Wired**: `WithReadContract()` set only `Config.ReadContract`, while `Read()` and `ReadFresh()` checked an unexported field that was never assigned, so a journal miss returned `ErrRecordNotFound` instead of reading from the `Source`. `Build()` now wires the contract through.
- **Hydration Wrote Store Data Back to the Sink**: Read-through and `HotLoad` hydration used the regular journal write, which added the key to the dirty set — store data was flushed back to the sink, and on reader-only instances the dirty set grew without bound. Hydration no longer touches the dirty set.
- **Stale Bulk Data Overwrote Newer Writes**: `ReadBulk` hydrated L2 with a plain `HSET` using a timestamp taken after the query, so a `Write()` landing during (or just before) the query could be overwritten by older store data. Bulk hydration now only fills journal misses.
- **Unflushed writes could silently expire (data loss)**: every write gave its payload a `KeyTTL` (default 30s) TTL before it was flushed, and `DrainBand` silently `ZREM`ed dirty keys whose payload had expired. A sink outage or backlog longer than `KeyTTL` therefore dropped writes with no metric or log. Unflushed payloads are now persistent (`PERSIST` in both the plain and content-dedup write scripts — `HSET` alone would keep the TTL of a previously flushed version), and the post-flush TTL is applied only after the sink confirms the write.
- **Content-dedup refresh could add a TTL to an unflushed payload**: a duplicate write now leaves an unflushed (persistent) payload untouched, and only extends a flushed payload's TTL — never shortening a hot key's longer TTL.
- **Flushed cold payloads were kept for `ActivityWindow`**: with `HotAwareFlush`, every flushed key's TTL was extended to `ActivityWindow` (default 4h), not just hot keys, inflating Redis memory by orders of magnitude. Cold keys now get `KeyTTL` after flush; only keys with a live hot marker get `ActivityWindow`.
- **TTL refreshes on read** (`RefreshHotTTL`, `shield.Read`) are now extend-only and skip unflushed payloads.
- **Degraded mode could lose updates**: when a Redis write failed, `WithDegradedModeDirect` wrote the new version straight to the datastore even if an older version of the same key was still pending in Redis; that older version's later flush (or a DLQ Upsert/ReInsert replay) then overwrote the newer data. Degraded mode now first checks Redis (`shield.HasPendingVersion`: dirty set and DLQ, both readable under `noeviction` OOM) and writes directly only when nothing is pending. Otherwise — including when Redis is unreachable, so pending versions cannot be ruled out — `Write()` returns the new `ErrDegradedWriteUnsafe` (wrapping `ErrRedisUnavailable`) without persisting anything; the caller retries and the write goes through Redis in order. **Behaviour change:** during a full Redis outage, degraded-mode writes now return errors instead of going direct; callers must not ack those upstream.
- **Batched writes were acknowledged before they were written (data loss)**: with `WithBatchedWrites`, `Write()` returned nil as soon as the entry was buffered, and a failed batch pipeline (timeout, network blip, failover, or OOM under `noeviction`) was only logged — every entry in it was silently dropped after the caller had already acked it upstream. `Write()` now waits for its own entry's journal write and returns that entry's error, so a failed batched write falls back to degraded mode or reaches the caller. Entries already queued at shutdown are flushed and answered by `StopBatcher`; writes when the batcher is not running go directly to Redis instead of hanging.
- **Script cache loss broke writes until restart**: the batched write path, the broadcast write path, and `BulkHydrateJournal` used a pre-loaded script SHA with no recovery, so after a Redis restart, failover, or `SCRIPT FLUSH` every such call failed with `NOSCRIPT` until the process restarted. All script call sites now reload and retry once on `NOSCRIPT`.
- **Batcher tied to the `Build` context**: cancelling the context passed to `Build` silently stopped the write batcher. It now runs until `DrainAndClose` (`StopBatcher`), and in-flight batches are no longer aborted by that cancellation. `StopBatcher` is also safe to call twice (it previously panicked).
- **Broadcast failure caused duplicate writes**: a failed broadcast `XADD` failed the whole `Write()` even though the journal write had succeeded, triggering a redundant degraded write. Broadcast failures are now logged; only the journal write's result is returned.
- **A write landing during an in-flight flush could be lost**: `CommitKeys` removed flushed keys from the dirty set by name, so a newer write to the same key that arrived while the batch's `BulkWrite` was running lost its dirty entry and never reached the datastore. Two writes in the same millisecond were also indistinguishable to the post-flush TTL guard, which could then expire the unflushed one. Every write now bumps a per-key sequence (`v` on the payload hash), `DrainBand` reports it (`FlushRecord.Seq`), and the engine commits via `CommitFlushed` — one atomic script per key that removes the dirty entry and applies the post-flush TTL only if the sequence is unchanged. Dead-lettering (duplicate key, contract violation, missing payload) is conditional the same way via `DeadLetterIfUnchanged`, so a failure on a superseded payload never dead-letters its replacement. Entries written before this change have no sequence and commit as before.
- **Secondary index memory outlived payloads**: index entries and per-key `idxv` hashes of cold keys lingered for up to `ActivityWindow` after their 30s post-flush payload expired, until the full sweeper reached them (a ~4 min pass), growing Redis memory without bound under sustained write load. A per-band index expiry queue (`sl:{ns}:idxexp:{band}`, scored by payload expiry) is now written whenever a payload gets or extends a TTL, and a pruner drains it every second, removing index entries within about a second of their payload expiring. Cost is proportional to what expires, not to index size. The pruner re-checks liveness, so a live or re-written key is never pruned. The full sweep remains as a safety net; `WithIndexSweepInterval(-1)` now disables only the sweep.
- **Panic on sink outage with `OnFlush` configured**: sinks return a nil result when `BulkWrite` fails outright, and the callback wrapper dereferenced it, crashing the flush goroutine (and the process) on every datastore error. The callback now receives an empty, non-nil `BulkWriteResult` alongside the error.
- **`Read()` never recorded reads**: `RecordRead` was only called from the deprecated `ReadOld`. The tiered `Read()` now records every tier (L1/L2 = hot, Source fallback = cold, errors included), so hot/cold read metrics are populated.
- **L1 hit-ratio query never matched**: `hit_total` has no `reason` label while `miss_total` does, so `rate(hit)/(rate(hit)+rate(miss))` returned no data. The dashboard and alert rule now `sum()` both sides.

## [1.0.7] - 2026-09-07

### Added
- **Hot/Cold CRN Regimes**: Introduced `HotLoad()`, `Read()`, and `IsHot()` for activity-driven TTL management. Active CRNs are pinned in the Redis journal with an extended `ActivityWindow` TTL (default 4h) for sub-millisecond reads, while inactive CRNs gracefully fall back to the backing Source.
- **Source Abstraction**: New `source.Source` interface and `source/docdb` implementation. The read path is now fully decoupled from the write path, mirroring the `sink.FlushSink` pattern. `NewSourceWithClient()` enables connection pool sharing between sink and source.
- **Queryable Journal**: Added `IndexContract` and `Query()` API for compound lookups against the Redis journal. Maintains secondary equality (`SET`) and range (`ZSET`) indexes, resolved safely in Cluster Mode via band-scoped `SINTER` and in-process range filtering.
- **Exactly-Once Delivery**: Added `WriteIdempotent()` backed by band-scoped Redis `SETNX EX` (key: `sl:{ns}:idem:{band}:{key}`) to safely handle Kafka/SQS message replays without polluting the dirty queue.
- **Content Deduplication**: Added `WithContentDedup(true)` builder option to enable xxHash64 payload fingerprinting via a dedicated Valkey-safe Lua script (`atomicDedupWriteLua`). Identical payloads only refresh the Redis TTL and skip redundant dirty-set queuing and sink writes.
- **DLQ Auto-Processor**: Added `WithDLQAutoProcess(interval, strategy)` builder option to run a background ticker that periodically drains and processes the Dead Letter Queue using configurable strategies (Ignore, Upsert, ReInsert).
- **Pre-Eviction Flusher**: Added a background engine goroutine that monitors `OldestDirtyScore()` per band and force-flushes before Redis `KeyTTL` expires the payload, preventing silent data loss during extreme ingest spikes.
- **Hot Marker Keys**: Introduced `sl:{ns}:hot:{band}:{crn}` Redis keys with `SET NX EX ActivityWindow` semantics. `IsHot()` is a single `EXISTS` call; `HotLoad()` sets this marker alongside the payload write.
- **Metrics Expansion**: Added `RecordWarmUp`, `RecordRead`, and `RecordHotSetSize` hooks to the `MetricsRecorder` interface for comprehensive hot/cold regime observability.
- **ReadWithTTL Pipeline**: Added `ReadWithTTL()` to the shield layer, fetching both payload and remaining TTL in a single Redis pipeline round-trip for lazy TTL refresh decisions.

### Changed
- **ReadContract Signature**: Updated `ReadContract` from `func(correlationKey string) ([]byte, error)` to `func(correlationKey string) (*source.ReadModel, error)`. The caller now returns a datastore-agnostic filter; the Source executes the query. This eliminates direct `mongo.Collection` references from domain contracts.
- **Lazy TTL Refresh**: Replaced fire-and-forget goroutines in the read path with a synchronous, lazy `PTTL` threshold check. If remaining TTL falls below 20% of `ActivityWindow`, the TTL is refreshed inline. This prevents goroutine storms at 100K+ TPS reads.
- **Index Maintenance Pipeline**: Shifted secondary index updates out of the atomic Lua script and into a Go-side Redis Pipeline (`UpdateIndexes()`). This eliminates the `cjson` dependency and guarantees compatibility with Valkey and OSS Redis forks where `cjson` is unavailable.
- **Domain Leakage Removal**: Removed `WriteOptions` (containing `ForceHot`, `ContentHash`, `DedupEnabled`, `IndexesJSON`) from the shield layer. The shield is now strictly infrastructure — hot/cold regime decisions, dedup hashing, and index extraction are orchestrated by the `Sluice` struct.
- **HotLoad TTL Extension**: `HotLoad()` now extends the payload hash TTL to `ActivityWindow` and sets the hot marker, rather than relying on the default `KeyTTL` (30s).
- **Type Consolidation**: Centralized all public types, interfaces, and contracts (`WriteContract`, `ReadContract`, `IndexContract`, `WriteModel`, `BulkWriteResult`, `SinkError`, `Query`, `QueryResult`, `DLQStrategy`, `DLQResult`) into `types.go` for a cleaner, more discoverable API surface.
- **Error Mapping**: `Read()` and `HotLoad()` now map an internal `source.ErrRecordNotFound` to the public `sluice.ErrRecordNotFound` sentinel, preventing internal package error leakage.

### Fixed
- **Cluster Mode Safety**: Secondary index keys (`sl:{ns}:idx:{band}:field:value`), range index keys (`sl:{ns}:ridx:{band}:field`), idempotency keys (`sl:{ns}:idem:{band}:{key}`), and hot marker keys (`sl:{ns}:hot:{band}:{crn}`) now correctly embed `{band}` hash tags, completely eliminating `CROSSSLOT` errors in Redis Cluster and Valkey Cluster environments.
- **Lua Type Mismatches**: Formatted millisecond timestamps as strings (`fmt.Sprintf("%.0f", ts)`) before passing to Lua scripts in both `Write()` and `flushBatch()`, resolving `ERR Lua redis lib command arguments must be strings or integers` errors that caused silent write failures in Redis/Valkey.
- **WriteDedup Script Binding**: Fixed `WriteDedup()` which was incorrectly using `atomicWriteLua` (4-arg script) instead of the dedicated `atomicDedupWriteLua` (5-arg script with hash comparison). Deduplication was previously non-functional.
- **Test Isolation (Redis)**: Fixed the `cleanRedisKeys` glob pattern from `fmt.Sprintf("sl:%s:", ns)` to `fmt.Sprintf("sl:%s:*", ns)`, enabling proper key cleanup between test runs and eliminating `ErrDuplicateIdempotencyKey` false positives.
- **Test Isolation (Kafka)**: Implemented unique Kafka topic and group ID generation per test run (`fmt.Sprintf("topic-%d", time.Now().UnixNano())`) to eliminate offset pollution and `OffsetOutOfRange` errors in CI/CD pipelines.
- **Goroutine Leaks in Tests**: Added `case <-ctx.Done(): return` to SQS and Kafka consumer loops alongside stop channels, preventing orphaned goroutines from triggering 5-minute global test timeouts.
- **Unexported Struct Fields**: Fixed `sqsEvent.CorrelationKey` being lowercase (`correlation_key`), which caused `json.Marshal` to silently omit the field and all SQS messages to arrive with empty correlation keys.
- **Return Type Mismatch**: Fixed `buildIntegrationSluice` returning `docdb.Sink` (value) instead of `*docdb.Sink` (pointer), resolving compile errors in integration tests.

## [1.0.2] - 2026-08-21

### Added
- **Explicit Cluster Mode Support**: Introduced `ClusterMode` boolean field to `RedisConfig` across root and `shield` packages to explicitly select between standalone (`redis.Client`) and cluster-aware (`redis.ClusterClient`) go-redis clients.
- **Valkey Cluster Testbed**: Added a 4-shard Valkey 9 cluster environment (`valkey-node-0..3` on ports 7001–7004) and initialization service (`valkey-cluster-init`) to `docker-compose.yml` for testing band/shard distribution.
- **Verification Script**: Added `scripts/verify_bands.sh` to check and validate whether sluice band hash-tags map to distinct master shards in Redis/Valkey clusters.
- **Exported Key Utilities**: Exported `BandForKey`, `PayloadKey`, `DirtyKey`, and `DLQKey` in `internal/shield` as single sources of truth for on-wire key formatting and testing assertions.

### Changed
- **Redis Key Naming Strategy**: Updated payload key formatting to include `{band}` hash tags (`sl:<namespace>:payload:{<band>}:<correlationKey>`). This ensures payload hashes and dirty/DLQ sorted sets co-locate on the same Redis cluster slot, preventing cross-slot errors in cluster mode.
- **Config Address & Credentials Plumbing**:
  - Updated `RedisConfig` address field (`Addrs`) to accept multiple endpoints without forcing cluster mode inference.
  - Fixed `toInternal()` in `config.go` to properly forward `Network`, `ClusterMode`, and `Username` parameters to `shield.RedisConfig`.
- **Example Runner Refactoring**: Updated `examples/nudge/documentdb/main.go` to support cluster configuration via environment variables (`REDIS_ADDRS`, `REDIS_CLUSTER_MODE`), improved shutdown lifecycle error handling, and robust argument validation.

### Fixed
- **ACL Authentication Silent Fallback**: Fixed an issue in `shield.New()` where `Username` was previously dropped during config conversion, causing connections to fallback silently to the `default` user.
- **Cross-Slot Execution in Lua Scripts**: Resolved potential `CROSSSLOT` script execution errors by strictly enforcing band hash tag co-location on all related keys in `atomicWriteLua`.
- **Flaky Integration Tests**: Fixed race conditions in DLQ auto-processor integration tests (`tests/integration/documentdb/dlq_auto_processor_test.go`) by adding `dlqProcessCounter` metrics tracking instead of polling transient Redis sorted-set depths.
- **Namespace Validation**: Added upfront validation in `shield.New()` to reject namespaces containing `{` or `}` characters that would conflict with Redis Cluster hash tag parsing.

## [1.0.1] - 2026-06-05

### Added
- **Opt-in High-Velocity Redis Write Batching**: Introduced an in-memory buffered pipeline layer for `Sluice.Write()` to combine multiple writes into a single Redis round-trip. This drops network traversal overhead from $N$ to $1$, making the library highly optimized for streams exceeding 10K writes/sec. Enable it via the new `.WithBatchedWrites(size, window)` builder option.
- **Pre-loaded Lua Script Optimization**: Shifted pipeline storage to use `EVALSHA` (`pipe.EvalSha`) by caching script hashes at client startup. This reduces massive TCP payload block overhead down to a 40-byte identifier per pipeline item.
- **Pipelined Volume Check Piggybacking**: Unified the band queue depth evaluation (`ZCARD`) directly behind the same pipeline payload as the batch writes. The engine retains automated volume draining triggers without adding sequential network penalties.
- **Lifecycle Integration**: Integrated background batch worker processes directly with the application's root context topology (`context.Context`). A SIGTERM or explicit service teardown safely intercepts the runtime loop to flush any remaining in-flight memory elements before close.
- **Data-Race Safety**: Added explicit inner slice memory deep-copy allocations during worker handoffs to guarantee full pointer separation from incoming stream appends.
- **Observability Enhancement**: Replaced silent error drops during pipeline executions with structural diagnostics leveraging structured `log/slog` reporting.

## [1.0.0] - 2026-06-05

### Added
- **DLQ Management Engine**: Introduced a high-level orchestration API (`Sluice.ProcessDLQ`) to inspect, drain, and clear records from the Dead Letter Queue.
- **Transactional DLQ Operations**: Added batch-oriented storage methods (`DrainDLQ`, `CommitDLQKeys`) inside the `shield` layer utilizing Redis pipelines (`HMGet`, `ZRem`, `Del`) for atomic state management.
- **Recovery Strategies**: Implemented three foundational recovery behaviors via `DLQStrategy`:
  - `DLQIgnore`: Logs and safely drops dead-letter records.
  - `DLQUpsert`: Re-runs the core execution contract with `Upsert=true` for data reconciliation.
  - `DLQReInsert`: Mutates correlation keys using a safety timestamp suffix (`DefaultKeyMutator`) and moves them back to the active execution queue.
- **Telemetry & Monitoring**: Added the `RecordDLQProcess` telemetry hook to the `MetricsRecorder` interface, supported by structured logger updates and placeholder `noop` implementations.
- **Kafka Readiness Probes**: Added a dedicated `_wait-kafka` recipe inside the `Makefile` utilizing `kafka-broker-api-versions` with a 60-second execution safety cutoff.

### Fixed
- **Kafka Topic Race Conditions**: Resolved intermittent `Unknown Topic Or Partition` test breaks by engineering an explicit `require.Eventually` barrier that polls broker partition metadata via `ReadPartitions` before proceeding.
- **Example Crash Path**: Remedied a critical fallback flaw in `examples/nudge/documentdb/main.go` where initialization connectivity errors failed to halt the runtime environment, ensuring it now correctly exits with `os.Exit(1)`.

### Changed
- **Linter Engine Update**: Replaced `golangci/golangci-lint-action@v6` inside the CI matrix with an explicit `curl`-based binary installation targeting `v2.4.0` directly to patch local/remote caching drift.
- **Test Infrastructure Stability**: Appended `--health-start-period 15s` to the MongoDB service setup in `.github/workflows/ci.yml` and a `start_period: 30s` to Kafka inside `docker-compose.yml` to gracefully account for intensive startup initialization delays.
- **Linter Simplification**: Migrated `.golangci.yml` to configuration `version: "2"`, purged the deprecated `disable-all` flag, and streamlined overall custom rule definitions in favor of standard system defaults.
- **Makefile Color Modernization**: Swapped rigid ANSI hardcoded color escapes across the build layer with platform-agnostic, portable `tput` terminal sequences.

### Removed
- **Dependency Hygiene**: Cleaned up duplicate, stale `github.com/redis/go-redis/v9 v9.5.1` entries from `go.sum`.

## [v1.0.0-alpha.1] - 2026-03-27

### 🚀 New Features
- Initial release of **sluice** — A wide-breadth Redis-shielded write batcher for document stores
- Redis as velocity shield for high-velocity write absorption
- Band partitioning with FNV-32a hashing (default 16 bands)
- Dual-trigger flush: time-based (250ms) or volume-based (batch size threshold)
- Degraded mode for direct-to-sink writes when Redis unavailable
- Pluggable metrics recorder for Prometheus/Datadog/CloudWatch
- Graceful shutdown with `DrainAndClose()`

### 🔧 Improvements
- **Cyclic import resolution** — Refactored internal package structure to eliminate import cycles
  - Moved shared types to `sink` package (lowest dependency)
  - Created internal types in `internal/shield` and `internal/engine`
  - Added type conversion wrappers in main package
- **Makefile enhancements**
  - Added `install-releaser` target for goreleaser auto-installation
  - Added `release` target for full GitHub release creation
  - Added `release-check` target for `.goreleaser.yml` validation
- **Simplified integration tests** (Redis + MongoDB only)
  - Removed Kafka/LocalStack dependencies
- **Documentation updates**
  - Enhanced README with Mermaid diagrams showing:
    - MongoDB Atlas vs AWS DocumentDB write path comparison
    - Write spike handling differences (single primary bottleneck)
    - Sluice architecture and solution pattern
  - Added detailed configuration examples
  - Updated testing instructions
- **CI/CD improvements**
  - Updated GitHub Actions workflows (`ci.yml`, `release.yml`)
  - Added MongoDB service to unit test jobs
  - Updated golangci-lint to v1.64.8 (compatible with v1 config format)
  - Fixed `.goreleaser.yml` deprecation warnings (`format` → `formats`)

### 🧹 Cleanup
- **Removed mock sink package** — Tests now use real `docdb.Sink` against actual MongoDB
  - Simplified test infrastructure
  - More realistic test coverage
  - Reduced maintenance burden
- **Removed unused services**
  - Kafka integration tests (no Kafka sink implementation)
  - SQS integration tests (no SQS sink implementation)
  - LocalStack dependencies

### 📦 Sinks
- **DocumentDB/MongoDB** (`sink/docdb`)
  - Bulk upserts to AWS DocumentDB or MongoDB
  - Connection pooling with configurable min/max pool sizes
  - Automatic retry on transient failures
  - Comprehensive error handling for bulk write exceptions

### 🔒 Security
- Go module dependencies pinned to specific versions
- CGO disabled for cross-platform builds
- No sensitive data logged or exposed

---

### Legend
- **Added** — New features or functionality
- **Changed** — Changes in existing functionality
- **Deprecated** — Soon-to-be removed features
- **Removed** — Removed features
- **Fixed** — Bug fixes
- **Security** — Security improvements
- **Improvements** — Non-breaking enhancements
- **Cleanup** — Code cleanup and refactoring

### Links:
- [v1.0.0-alpha.1](https://github.com/hussainpithawala/sluice-go/releases/tag/v1.0.0-alpha.1)