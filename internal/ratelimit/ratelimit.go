package ratelimit

import (
	"sync"
	"time"
)

// Clock lets tests control time.
type Clock interface {
	Now() time.Time
}

// SystemClock is the real clock.
type SystemClock struct{}

// Now returns the current time.
func (SystemClock) Now() time.Time { return time.Now() }

// Limit allows Rate requests per second on average, with bursts of up to Burst.
// Rate must be > 0 and Burst >= 1. Config validation guarantees that.
type Limit struct {
	Rate  float64
	Burst int
}

// Limiter decides whether the request identified by key may proceed.
// When it may not, retryAfter says how long the caller should wait.
type Limiter interface {
	Allow(key string, lim Limit) (allowed bool, retryAfter time.Duration)
}

const defaultSweepEvery = time.Minute

// TokenBucket is an in-memory limiter. It uses GCRA, which behaves like a token
// bucket but stores one timestamp per key (the "theoretical arrival time", TAT)
// and uses only integer time arithmetic, so there is no float drift.
// It is safe for concurrent use.
type TokenBucket struct {
	clock      Clock
	sweepEvery time.Duration

	mu        sync.Mutex
	tat       map[string]time.Time
	lastSweep time.Time
}

// NewTokenBucket returns a limiter. A nil clock means the real clock.
// we are creating the struct means allocating it the memeory then return a pointer which will be used by others
func NewTokenBucket(clock Clock) *TokenBucket {
	if clock == nil {
		clock = SystemClock{} // If no clock is passed, use the real computer time
	}
	return &TokenBucket{
		clock:      clock,
		sweepEvery: defaultSweepEvery,
		tat:        make(map[string]time.Time),
		lastSweep:  clock.Now(),
	}
}

// Allow reports whether the request for key may proceed under lim.
func (tb *TokenBucket) Allow(key string, lim Limit) (bool, time.Duration) {
	if lim.Rate <= 0 || lim.Burst < 1 {
		return true, 0 // invalid limits never reach here: config validation rejects them
	}
	interval := time.Duration(float64(time.Second) / lim.Rate) // time between two requests at the steady rate
	if interval < 1 {
		interval = 1
	}
	tau := time.Duration(lim.Burst-1) * interval // how far ahead of "now" the bucket may run

	now := tb.clock.Now()

	tb.mu.Lock()
	defer tb.mu.Unlock()
	tb.sweep(now)

	tat, ok := tb.tat[key]
	if !ok || tat.Before(now) {
		tat = now // a key we have not seen, or one that has fully recovered
	}
	if earliest := tat.Add(-tau); now.Before(earliest) {
		return false, earliest.Sub(now)
	}
	tb.tat[key] = tat.Add(interval)
	return true, 0
}

// sweep deletes keys whose allowance is full again. Deleting them loses nothing,
// because a missing key is treated exactly like a full one. The caller holds mu.
func (tb *TokenBucket) sweep(now time.Time) {
	if now.Sub(tb.lastSweep) < tb.sweepEvery {
		return
	}
	tb.lastSweep = now
	for k, tat := range tb.tat {
		if !tat.After(now) {
			delete(tb.tat, k)
		}
	}
}

// size returns the number of tracked keys. Used by tests.
func (tb *TokenBucket) size() int {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	return len(tb.tat)
}
