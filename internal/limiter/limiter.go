// Package limiter provides lightweight, concurrency-safe rate limiters.
package limiter

import (
	"math"
	"sync"
	"time"
)

// TokenBucket limits events to a sustained rate per second with a bounded burst.
type TokenBucket struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

// NewTokenBucket creates a token bucket initialized with a full burst of tokens.
// Nonpositive burst creates a bucket that denies every request; negative rate is
// treated as zero (no refill after the initial burst).
func NewTokenBucket(rate float64, burst int) *TokenBucket {
	return NewTokenBucketAt(rate, burst, time.Now())
}

// NewTokenBucketAt creates a token bucket anchored at start.
// Nonfinite (NaN/Inf) or negative rates are clamped to zero (no refill).
func NewTokenBucketAt(rate float64, burst int, start time.Time) *TokenBucket {
	if math.IsNaN(rate) || math.IsInf(rate, 0) || rate < 0 {
		rate = 0
	}
	if burst < 0 {
		burst = 0
	}
	return &TokenBucket{
		rate:   rate,
		burst:  float64(burst),
		tokens: float64(burst),
		last:   start,
	}
}

// Allow reports whether one event may proceed at the current time and consumes
// one token on success.
func (tb *TokenBucket) Allow() bool {
	return tb.AllowAt(time.Now())
}

// AllowAt reports whether one event may proceed at now and consumes one token
// on success.
func (tb *TokenBucket) AllowAt(now time.Time) bool {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	if elapsed := now.Sub(tb.last).Seconds(); elapsed > 0 {
		tb.tokens = min(tb.burst, tb.tokens+elapsed*tb.rate)
		tb.last = now
	}
	if tb.tokens < 1 {
		return false
	}
	tb.tokens--
	return true
}
