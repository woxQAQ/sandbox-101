package limiter_test

import (
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/woxQAQ/silo/internal/limiter"
)

func TestTokenBucketBurstRefillAndCap(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	tb := limiter.NewTokenBucketAt(2, 3, t0)

	// Full initial burst of 3 passes; 4th is denied.
	for i := range 3 {
		if !tb.AllowAt(t0) {
			t.Fatalf("burst call %d denied", i)
		}
	}
	if tb.AllowAt(t0) {
		t.Fatal("call beyond burst allowed")
	}

	// Backward timestamps do not grant tokens or corrupt bucket state.
	if tb.AllowAt(t0.Add(-5 * time.Second)) {
		t.Fatal("backward timestamp allowed a token")
	}

	// 250ms at 2/s gives 0.5 tokens (still denied); another 250ms reaches 1 token.
	if tb.AllowAt(t0.Add(250 * time.Millisecond)) {
		t.Fatal("fractional token allowed")
	}
	if !tb.AllowAt(t0.Add(500 * time.Millisecond)) {
		t.Fatal("refilled token denied")
	}
	if tb.AllowAt(t0.Add(500 * time.Millisecond)) {
		t.Fatal("extra token allowed after refill")
	}

	// Long idle caps tokens at burst (3), not unbounded accumulation.
	tLater := t0.Add(time.Hour)
	for i := range 3 {
		if !tb.AllowAt(tLater) {
			t.Fatalf("post-idle burst call %d denied", i)
		}
	}
	if tb.AllowAt(tLater) {
		t.Fatal("post-idle bucket exceeded burst cap")
	}
}

func TestTokenBucketZeroAndNegativeBounds(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)

	zeroBurst := limiter.NewTokenBucketAt(10, 0, t0)
	if zeroBurst.AllowAt(t0) || zeroBurst.AllowAt(t0.Add(time.Minute)) {
		t.Fatal("zero-burst bucket allowed a token")
	}

	negBurst := limiter.NewTokenBucketAt(10, -5, t0)
	if negBurst.AllowAt(t0) {
		t.Fatal("negative-burst bucket allowed a token")
	}

	negRate := limiter.NewTokenBucketAt(-10, 1, t0)
	if !negRate.AllowAt(t0) {
		t.Fatal("initial burst token denied for negative rate")
	}
	if negRate.AllowAt(t0.Add(time.Hour)) {
		t.Fatal("negative-rate bucket refilled")
	}

	for _, nonFinite := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		tb := limiter.NewTokenBucketAt(nonFinite, 1, t0)
		if !tb.AllowAt(t0) {
			t.Fatalf("initial burst token denied for rate %v", nonFinite)
		}
		if tb.AllowAt(t0.Add(time.Hour)) {
			t.Fatalf("nonfinite rate %v bypassed rate limit", nonFinite)
		}
	}
}

func TestTokenBucketConcurrentAllow(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	tb := limiter.NewTokenBucketAt(0, 25, t0)

	var allowed atomic.Int32
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 20 {
				if tb.AllowAt(t0) {
					allowed.Add(1)
				}
			}
		})
	}
	wg.Wait()
	if got := allowed.Load(); got != 25 {
		t.Fatalf("concurrent allowed = %d, want 25", got)
	}
}
