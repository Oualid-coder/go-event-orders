package kafka

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestBackoffCeilingGrowsExponentiallyUntilMax(t *testing.T) {
	b := Backoff{Base: 100 * time.Millisecond, Max: time.Second}

	assert.Equal(t, 100*time.Millisecond, b.ceiling(0))
	assert.Equal(t, 100*time.Millisecond, b.ceiling(1))
	assert.Equal(t, 200*time.Millisecond, b.ceiling(2))
	assert.Equal(t, 400*time.Millisecond, b.ceiling(3))
	assert.Equal(t, 800*time.Millisecond, b.ceiling(4))
	assert.Equal(t, time.Second, b.ceiling(5))
	assert.Equal(t, time.Second, b.ceiling(500), "must not overflow")
}

func TestBackoffDelayIsJitteredWithinCeiling(t *testing.T) {
	b := Backoff{Base: 10 * time.Millisecond, Max: 80 * time.Millisecond}

	seen := make(map[time.Duration]struct{})
	for range 200 {
		d := b.Delay(3)
		assert.GreaterOrEqual(t, d, time.Duration(0))
		assert.LessOrEqual(t, d, 40*time.Millisecond)
		seen[d] = struct{}{}
	}
	assert.Greater(t, len(seen), 1, "delays must vary")
}

func TestBackoffZeroValueDoesNotWait(t *testing.T) {
	assert.Zero(t, Backoff{}.Delay(3))
}
