package engine

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAdaptiveBatch_NewDefaults(t *testing.T) {
	ab := NewAdaptiveBatch(5000, 100, 3*time.Second)
	require.Equal(t, 5000, ab.Size())
}

func TestAdaptiveBatch_QuarterOnTimeout(t *testing.T) {
	ab := NewAdaptiveBatch(1000, 100, 3*time.Second)
	ab.Adjust(0, true)
	assert.Equal(t, 250, ab.Size())
	ab.Adjust(0, true)
	assert.Equal(t, 100, ab.Size(), "clamped to Min")
}

func TestAdaptiveBatch_FloorAtMin(t *testing.T) {
	ab := NewAdaptiveBatch(400, 100, 3*time.Second)
	ab.Adjust(0, true) // 400/4 = 100
	assert.Equal(t, 100, ab.Size())
	ab.Adjust(0, true) // 100/4 = 25 → clamped to 100
	assert.Equal(t, 100, ab.Size())
}

func TestAdaptiveBatch_GrowOnFastFlush(t *testing.T) {
	ab := NewAdaptiveBatch(1000, 100, 3*time.Second)
	ab.GrowEnabled = true
	ab.current = 500
	ab.Adjust(1*time.Second, false) // under target → grow 10%
	assert.Equal(t, 550, ab.Size())
}

func TestAdaptiveBatch_NoGrowWhenDisabled(t *testing.T) {
	ab := NewAdaptiveBatch(1000, 100, 3*time.Second)
	ab.current = 500
	ab.Adjust(1*time.Second, false) // under target but GrowEnabled=false → hold
	assert.Equal(t, 500, ab.Size())
}

func TestAdaptiveBatch_CeilAtMax(t *testing.T) {
	ab := NewAdaptiveBatch(1000, 100, 3*time.Second)
	ab.GrowEnabled = true
	ab.current = 995
	ab.Adjust(1*time.Second, false) // 995 + 99 = 1094 → clamped to 1000
	assert.Equal(t, 1000, ab.Size())
}

func TestAdaptiveBatch_HoldSteadyAtTarget(t *testing.T) {
	ab := NewAdaptiveBatch(1000, 100, 3*time.Second)
	ab.GrowEnabled = true
	ab.current = 500
	ab.Adjust(3*time.Second, false) // at target → hold
	assert.Equal(t, 500, ab.Size())
}

func TestAdaptiveBatch_HoldSteadyAboveTarget(t *testing.T) {
	ab := NewAdaptiveBatch(1000, 100, 3*time.Second)
	ab.GrowEnabled = true
	ab.current = 500
	ab.Adjust(4*time.Second, false) // above target → hold
	assert.Equal(t, 500, ab.Size())
}

func TestAdaptiveBatch_MinGrowByOne(t *testing.T) {
	ab := NewAdaptiveBatch(1000, 1, 3*time.Second)
	ab.GrowEnabled = true
	ab.current = 5
	ab.Adjust(1*time.Second, false) // 5 + 0 (int div) → ensure at least +1
	assert.Equal(t, 6, ab.Size())
}

func TestAdaptiveBatch_SeedClampsToRange(t *testing.T) {
	ab := NewAdaptiveBatch(1000, 100, 3*time.Second)
	ab.Seed(500)
	assert.Equal(t, 500, ab.Size())

	ab.Seed(50) // below min
	assert.Equal(t, 100, ab.Size())

	ab.Seed(2000) // above max
	assert.Equal(t, 1000, ab.Size())
}

func TestAdaptiveBatch_RecoverFromTimeout(t *testing.T) {
	ab := NewAdaptiveBatch(1000, 100, 3*time.Second)
	ab.GrowEnabled = true
	// Timeout quarters aggressively
	ab.Adjust(0, true) // 250
	ab.Adjust(0, true) // 100 (clamped to Min)
	assert.Equal(t, 100, ab.Size())

	// Successful fast flushes grow back
	for i := 0; i < 30; i++ {
		ab.Adjust(500*time.Millisecond, false)
	}
	assert.Greater(t, ab.Size(), 300)
	assert.LessOrEqual(t, ab.Size(), 1000)
}

func TestAdaptiveBatch_GrowDisabled_ShrinkStaysAtMin(t *testing.T) {
	ab := NewAdaptiveBatch(500, 100, 3*time.Second)
	ab.GrowEnabled = false

	ab.Adjust(0, true) // 125
	ab.Adjust(0, true) // 100 (min)
	assert.Equal(t, 100, ab.Size())

	for i := 0; i < 50; i++ {
		ab.Adjust(100*time.Millisecond, false)
	}
	assert.Equal(t, 100, ab.Size(), "without GrowEnabled, size cannot recover from min")
}
