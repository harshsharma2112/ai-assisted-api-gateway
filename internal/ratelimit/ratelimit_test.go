package ratelimit

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock { return &fakeClock{t: time.Unix(1_000_000, 0)} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

var lim3 = Limit{Rate: 1, Burst: 3} // 1 request per second, bursts of 3

func exhaust(t *testing.T, tb *TokenBucket, key string) {
	t.Helper()
	for i := 0; i < 3; i++ {
		if ok, _ := tb.Allow(key, lim3); !ok {
			t.Fatalf("request %d rejected, want allowed (burst of 3)", i+1)
		}
	}
}

func TestBurstThenReject(t *testing.T) {
	tb := NewTokenBucket(newFakeClock())
	exhaust(t, tb, "k")

	ok, retry := tb.Allow("k", lim3)
	if ok {
		t.Fatal("4th request allowed, want rejected")
	}
	if retry != time.Second {
		t.Errorf("retryAfter = %v, want %v", retry, time.Second)
	}
}

func TestRefillAndExactBoundary(t *testing.T) {
	clock := newFakeClock()
	tb := NewTokenBucket(clock)
	exhaust(t, tb, "k")

	clock.Advance(999 * time.Millisecond)
	ok, retry := tb.Allow("k", lim3)
	if ok || retry != time.Millisecond {
		t.Fatalf("at 999ms: allowed = %v retryAfter = %v, want rejected with 1ms", ok, retry)
	}

	clock.Advance(time.Millisecond) // exactly one second after the burst
	if ok, _ := tb.Allow("k", lim3); !ok {
		t.Fatal("at exactly 1s: rejected, want allowed")
	}
	if ok, _ := tb.Allow("k", lim3); ok {
		t.Error("second request right after the refill allowed, want rejected")
	}
}

func TestIndependentKeys(t *testing.T) {
	tb := NewTokenBucket(newFakeClock())
	exhaust(t, tb, "a")

	if ok, _ := tb.Allow("a", lim3); ok {
		t.Error("key a: allowed after exhausting its burst, want rejected")
	}
	if ok, _ := tb.Allow("b", lim3); !ok {
		t.Error("key b: rejected, want allowed (separate allowance)")
	}
}

func TestEvictionKeepsActiveRemovesIdle(t *testing.T) {
	clock := newFakeClock()
	tb := NewTokenBucket(clock)
	tb.sweepEvery = time.Millisecond
	lim := Limit{Rate: 1, Burst: 1}

	tb.Allow("idle", lim) // recovers after 1s
	clock.Advance(500 * time.Millisecond)
	tb.Allow("active", lim)               // recovers 1s after this, at t+1.5s
	clock.Advance(600 * time.Millisecond) // now t+1.1s
	tb.Allow("probe", lim)                // triggers the sweep

	if _, ok := tb.tat["idle"]; ok {
		t.Error("idle key still tracked, want it swept")
	}
	if _, ok := tb.tat["active"]; !ok {
		t.Error("active key was swept, want it kept")
	}
	if got := tb.size(); got != 2 {
		t.Errorf("size = %d, want 2 (active and probe)", got)
	}
}

func TestConcurrentNeverExceedsBurst(t *testing.T) {
	tb := NewTokenBucket(newFakeClock()) // time stands still, so exactly Burst requests may pass
	lim := Limit{Rate: 1, Burst: 10}

	var allowed atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if ok, _ := tb.Allow("k", lim); ok {
				allowed.Add(1)
			}
		}()
	}
	wg.Wait()

	if got := allowed.Load(); got != 10 {
		t.Errorf("allowed = %d, want exactly 10", got)
	}
}

func BenchmarkAllowSameKey(b *testing.B) {
	tb := NewTokenBucket(nil)
	lim := Limit{Rate: 1e6, Burst: 1000}
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			tb.Allow("k", lim)
		}
	})
}

func BenchmarkAllowManyKeys(b *testing.B) {
	tb := NewTokenBucket(nil)
	lim := Limit{Rate: 1e6, Burst: 1000}
	keys := make([]string, 1024)
	for i := range keys {
		keys[i] = fmt.Sprintf("k%d", i)
	}
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			tb.Allow(keys[i%len(keys)], lim)
			i++
		}
	})
}
