package documentdb

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/hussainpithawala/sluice-go/internal/shield"
)

// seedDLQ writes a payload and places the key into the DLQ sorted set
// for band, bypassing the engine's dead-letter path.
func seedDLQ(t *testing.T, ctx context.Context, s *shield.Shield, rc redis.UniversalClient, ck string, payload []byte) int {
	t.Helper()
	band := s.BandFor(ck)

	// Write payload hash.
	wr, err := s.Write(ctx, ck, payload, nil)
	require.NoError(t, err)
	_ = wr

	// Move from dirty to DLQ: remove from dirty ZSET, add to DLQ ZSET.
	dirtyKey := shield.DirtyKey(s.Namespace(), band)
	dlqKey := shield.DLQKey(s.Namespace(), band)
	now := float64(time.Now().UnixMilli())

	pipe := rc.Pipeline()
	pipe.ZRem(ctx, dirtyKey, ck)
	pipe.ZAdd(ctx, dlqKey, redis.Z{Score: now, Member: ck})
	_, err = pipe.Exec(ctx)
	require.NoError(t, err)

	return band
}

func TestParkDLQKeys_PersistsPayloads(t *testing.T) {
	s := newTestShield(t, "test_park_persist")
	defer func() { _ = s.Close() }()
	ctx := context.Background()
	rc := s.Client()

	ck := "park_persist_001"
	payload := []byte(`{"data":"important"}`)
	band := seedDLQ(t, ctx, s, rc, ck, payload)

	require.NoError(t, s.ParkDLQKeys(ctx, band, []string{ck}))

	// Parked set has the key.
	depth, err := s.ParkedDepth(ctx, band)
	require.NoError(t, err)
	assert.Equal(t, int64(1), depth)

	// DLQ set is empty for this band.
	dlqDepth, err := rc.ZCard(ctx, shield.DLQKey(s.Namespace(), band)).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(0), dlqDepth)

	// Payload exists with no TTL (persisted).
	payloadKey := shield.PayloadKey(s.Namespace(), band, ck)
	ttl := rc.TTL(ctx, payloadKey).Val()
	assert.Equal(t, time.Duration(-1), ttl, "parked payload must be persistent (no TTL)")

	readPayload := rc.HGet(ctx, payloadKey, "d").Val()
	assert.Equal(t, string(payload), readPayload)
}

func TestDrainParked_ReturnsRecordsAndCleansUp(t *testing.T) {
	s := newTestShield(t, "test_drain_parked")
	defer func() { _ = s.Close() }()
	ctx := context.Background()
	rc := s.Client()

	keys := []string{"drain_p_001", "drain_p_002", "drain_p_003"}
	for _, ck := range keys {
		p := []byte(fmt.Sprintf(`{"key":"%s"}`, ck))
		seedDLQ(t, ctx, s, rc, ck, p)
	}

	// Park all keys per band.
	bandKeys := make(map[int][]string)
	for _, ck := range keys {
		b := s.BandFor(ck)
		bandKeys[b] = append(bandKeys[b], ck)
	}
	for b, bk := range bandKeys {
		require.NoError(t, s.ParkDLQKeys(ctx, b, bk))
	}

	// Drain all parked records.
	var allRecords []shield.FlushRecord
	for b := 0; b < s.BandCount(); b++ {
		records, err := s.DrainParked(ctx, b, 100)
		require.NoError(t, err)
		allRecords = append(allRecords, records...)
	}
	assert.Len(t, allRecords, len(keys))

	// Parked sets are empty.
	for b := 0; b < s.BandCount(); b++ {
		depth, err := s.ParkedDepth(ctx, b)
		require.NoError(t, err)
		assert.Equal(t, int64(0), depth, "band %d parked set should be empty after drain", b)
	}

	// Payloads are deleted.
	for _, ck := range keys {
		b := s.BandFor(ck)
		payloadKey := shield.PayloadKey(s.Namespace(), b, ck)
		exists, err := rc.Exists(ctx, payloadKey).Result()
		require.NoError(t, err)
		assert.Equal(t, int64(0), exists, "payload for %s should be deleted after drain", ck)
	}
}

func TestFlushLock_Contention(t *testing.T) {
	s := newTestShield(t, "test_lock_contention")
	defer func() { _ = s.Close() }()
	ctx := context.Background()

	band := 0
	lockTTL := 5 * time.Second

	acquired, err := s.TryFlushLock(ctx, band, lockTTL)
	require.NoError(t, err)
	assert.True(t, acquired, "first lock attempt should succeed")

	acquired2, err := s.TryFlushLock(ctx, band, lockTTL)
	require.NoError(t, err)
	assert.False(t, acquired2, "second lock attempt should fail while lock is held")

	require.NoError(t, s.ReleaseFlushLock(ctx, band))

	acquired3, err := s.TryFlushLock(ctx, band, lockTTL)
	require.NoError(t, err)
	assert.True(t, acquired3, "lock should be acquirable after release")

	require.NoError(t, s.ReleaseFlushLock(ctx, band))
}

func TestAdaptiveBatchSize_SharedViaRedis(t *testing.T) {
	s := newTestShield(t, "test_adaptive_shared")
	defer func() { _ = s.Close() }()
	ctx := context.Background()

	val, err := s.GetAdaptiveBatchSize(ctx)
	require.NoError(t, err)
	assert.Equal(t, 0, val, "initial value should be 0")

	require.NoError(t, s.SetAdaptiveBatchSize(ctx, 750))

	val, err = s.GetAdaptiveBatchSize(ctx)
	require.NoError(t, err)
	assert.Equal(t, 750, val)

	require.NoError(t, s.SetAdaptiveBatchSize(ctx, 300))
	val, err = s.GetAdaptiveBatchSize(ctx)
	require.NoError(t, err)
	assert.Equal(t, 300, val)
}

func TestParkedDepth_EmptyBand(t *testing.T) {
	s := newTestShield(t, "test_parked_empty")
	defer func() { _ = s.Close() }()
	ctx := context.Background()

	depth, err := s.ParkedDepth(ctx, 0)
	require.NoError(t, err)
	assert.Equal(t, int64(0), depth)
}
