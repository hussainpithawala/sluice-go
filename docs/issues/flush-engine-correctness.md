# RFP: Correctness Fixes for Redis-Backed Write-Ahead Flush Engines

**Status:** Implemented  
**Date:** 2026-12-03  
**Scope:** Any system that journals writes in Redis and batch-flushes them to a backing store via a two-phase commit protocol.

---

## Background

A class of systems exists where writes are first journalled in Redis (sorted set + payload hash) and then periodically flushed in batches to a durable backing store (e.g., MongoDB, DynamoDB). The flush loop drains dirty keys, applies a bulk write to the sink, then commits the result back to Redis — removing flushed keys from the dirty set, dead-lettering permanent failures, and leaving transient failures for retry.

This architecture introduces four correctness hazards when the flush timeout, retry cap, dead-letter queue, and distributed locking subsystems interact under real-world latency and concurrency.

---

## Problem 1 — Livelock on Slow Sink Acknowledgement

**Trigger:** The sink's bulk write completes successfully, but the total round-trip latency exceeds the flush context deadline.

**Mechanism:** The post-write commit phase (remove from dirty set, apply TTL) runs under the same context as the bulk write. When the context has already expired, the commit silently fails. The batch remains in the dirty set and is re-drained and re-applied on every subsequent flush cycle — indefinitely. Zero records are ever committed. The backlog grows without bound.

**Contributing factor:** The flush timeout is derived as a fixed multiplier of the flush window (e.g., `4x`). A small flush window (250ms) produces a dangerously short timeout (1s) that is easily exceeded by the backing store under load.

**Fix:**
1. Decouple the commit context from the flush context. After a successful bulk write, commit using a fresh short-lived context (e.g., 5s). The expensive work is done; the commit is a few fast Redis calls.
2. Enforce a floor on the derived timeout (e.g., 10s) so that small flush windows cannot produce timeouts shorter than the sink's realistic tail latency.
3. Shrink the adaptive batch size more aggressively on timeout (quarter instead of halve) to converge faster when the sink is slow.

---

## Problem 2 — Retry Cap Routes Records to Success Path

**Trigger:** A record exceeds the maximum transient retry attempts and is dead-lettered.

**Mechanism:** The retry cap enforcement removes capped keys from the transient failure map before the success/failure partition runs. The partition logic computes success keys as `all - permanent - transient`. Since capped keys are no longer in the transient set, they are classified as successes. The commit phase then applies a short post-flush TTL to their payloads, overwriting the dead-letter queue's long retention TTL (e.g., 7 days). The payloads silently expire within minutes. The system counts them as flushed.

**Fix:** Do not remove capped keys from the transient failure map. They remain excluded from the success set, and the commit phase never touches them. This is a one-line deletion.

---

## Problem 3 — Dead-Letter Parking Deletes Payloads

**Trigger:** A DLQ record exceeds the maximum replay attempts and is "parked" (retired from active processing).

**Mechanism:** The park operation calls the same commit function used for successfully processed DLQ records. That function deletes the payload hash and removes the key from the DLQ sorted set — the success path. The parked record is destroyed and counted as succeeded. No parked set exists; the data is unrecoverable.

**Fix:** Introduce a dedicated park operation that moves the key from the DLQ sorted set to a separate parked sorted set (scored by park timestamp) without deleting the payload. The payload remains inspectable and recoverable.

---

## Problem 4 — Shutdown Drain Bypasses the Distributed Flush Lock

**Trigger:** A pod shuts down (rolling restart, scale-down) and drains its remaining dirty records.

**Mechanism:** The drain path calls the flush function directly, bypassing the advisory per-band lock that prevents concurrent flushes from multiple pods. During a rolling restart, every draining pod flushes the same dirty set simultaneously, producing duplicate writes proportional to the pod count (measured at 1.89x amplification per shutdown event). If another pod holds the lock and is killed mid-flush, the lock persists for its full TTL (flush timeout + guard), stalling the band.

**Contributing factor:** The lock release runs under the flush context. When the flush times out, the release also fails, leaving the lock until its Redis TTL expires.

**Fix:**
1. Make the drain path lock-aware: attempt a short lock acquisition (e.g., 2s), fall back to lockless flush if unavailable. This eliminates duplicates when the lock is free, and avoids blocking shutdown when it is not.
2. Release the lock using a fresh context (not the flush context) so that timed-out flushes do not leave stale locks.

---

## Verification Criteria

| Problem | Pass condition |
|---|---|
| 1 — Livelock | With sink ack latency exceeding the flush timeout, committed records > 0 and the backlog drains. The derived timeout for a 250ms flush window is >= 10s. |
| 2 — Retry cap | After retry cap exhaustion, capped keys retain the DLQ retention TTL (not the post-flush TTL). They do not appear in the success set. |
| 3 — DLQ park | After max DLQ attempts, parked keys exist in the parked sorted set with their payloads intact. The commit (delete) path is not invoked. |
| 4 — Drain lock | During a rolling restart with the flush lock enabled, drain attempts to acquire the lock, falls back gracefully, and duplicate write amplification is reduced vs. the lockless baseline. Lock release succeeds even after flush timeout. |
