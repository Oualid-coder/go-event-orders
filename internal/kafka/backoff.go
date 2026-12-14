package kafka

import (
	"math/rand/v2"
	"time"
)

// Backoff computes retry delays: exponential growth capped at Max, with full
// jitter so that consumers failing together do not retry in lockstep.
type Backoff struct {
	Base time.Duration
	Max  time.Duration
}

// ceiling returns the un-jittered upper bound for a 1-based attempt:
// Base * 2^(attempt-1), capped at Max.
func (b Backoff) ceiling(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	delay := b.Base
	for range attempt - 1 {
		delay *= 2
		if delay >= b.Max || delay <= 0 { // <= 0 guards against overflow
			return b.Max
		}
	}
	return min(delay, b.Max)
}

// Delay returns how long to wait after the given failed attempt (1-based): a
// uniformly random duration in [0, ceiling].
func (b Backoff) Delay(attempt int) time.Duration {
	ceiling := b.ceiling(attempt)
	if ceiling <= 0 {
		return 0
	}
	//nolint:gosec // jitter does not need a cryptographic source
	return time.Duration(rand.Int64N(int64(ceiling) + 1))
}
