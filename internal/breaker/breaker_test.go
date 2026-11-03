package breaker

import (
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

var testCfg = Config{FailureThreshold: 3, OpenDuration: 10 * time.Second, MaxProbes: 2}

// admit takes one request through the breaker and reports its outcome.
func admit(t *testing.T, b *Breaker, o Outcome) {
	t.Helper()
	done, ok := b.Allow()
	if !ok {
		t.Fatalf("Allow rejected, want admitted (state %v)", b.State())
	}
	done(o)
}

// openIt trips a fresh breaker with testCfg.FailureThreshold failures.
func openIt(t *testing.T, b *Breaker) {
	t.Helper()
	for i := 0; i < testCfg.FailureThreshold; i++ {
		admit(t, b, Failure)
	}
	if b.State() != Open {
		t.Fatalf("state = %v, want open", b.State())
	}
}

func wantState(t *testing.T, b *Breaker, want State) {
	t.Helper()
	if got := b.State(); got != want {
		t.Errorf("state = %v, want %v", got, want)
	}
}

func TestClosedOpensAtThreshold(t *testing.T) {
	b := New(testCfg, newFakeClock())
	admit(t, b, Failure)
	admit(t, b, Failure)
	wantState(t, b, Closed) // two failures are not enough

	admit(t, b, Failure)
	wantState(t, b, Open)
	if _, ok := b.Allow(); ok {
		t.Error("Allow admitted a request while open")
	}
}

func TestSuccessResetsConsecutiveFailures(t *testing.T) {
	b := New(testCfg, newFakeClock())
	admit(t, b, Failure)
	admit(t, b, Failure)
	admit(t, b, Success) // breaks the streak
	admit(t, b, Failure)
	admit(t, b, Failure)
	wantState(t, b, Closed) // only two failures since the success
}

func TestIgnoredNeitherOpensNorResets(t *testing.T) {
	b := New(testCfg, newFakeClock())
	for i := 0; i < 10; i++ {
		admit(t, b, Ignored)
	}
	wantState(t, b, Closed) // client cancels never open the breaker

	admit(t, b, Failure)
	admit(t, b, Failure)
	admit(t, b, Ignored) // does not reset the streak
	admit(t, b, Failure)
	wantState(t, b, Open)
}

func TestOpenRejectsUntilTimeoutThenHalfOpen(t *testing.T) {
	clock := newFakeClock()
	b := New(testCfg, clock)
	openIt(t, b)

	clock.Advance(testCfg.OpenDuration - time.Nanosecond)
	if _, ok := b.Allow(); ok {
		t.Fatal("admitted one nanosecond before the open duration ended")
	}

	clock.Advance(time.Nanosecond)
	if _, ok := b.Allow(); !ok {
		t.Fatal("rejected at exactly the open duration, want a probe admitted")
	}
	wantState(t, b, HalfOpen)
}

func TestHalfOpenSuccessCloses(t *testing.T) {
	clock := newFakeClock()
	b := New(testCfg, clock)
	openIt(t, b)
	clock.Advance(testCfg.OpenDuration)

	p1, ok1 := b.Allow()
	p2, ok2 := b.Allow()
	if !ok1 || !ok2 {
		t.Fatalf("probes admitted = %v, %v, want both", ok1, ok2)
	}
	if _, ok := b.Allow(); ok {
		t.Error("third probe admitted, want at most MaxProbes (2)")
	}

	p1(Success)
	wantState(t, b, HalfOpen) // one of two probes is not enough
	p2(Success)
	wantState(t, b, Closed)

	if _, ok := b.Allow(); !ok {
		t.Error("closed breaker rejected a request")
	}
}

func TestHalfOpenFailureReopens(t *testing.T) {
	clock := newFakeClock()
	b := New(testCfg, clock)
	openIt(t, b)
	clock.Advance(testCfg.OpenDuration)

	probe, _ := b.Allow()
	probe(Failure)
	wantState(t, b, Open)
	if _, ok := b.Allow(); ok {
		t.Error("admitted right after reopening, want the open duration to start over")
	}

	clock.Advance(testCfg.OpenDuration)
	if _, ok := b.Allow(); !ok {
		t.Error("rejected after the new open duration, want a probe")
	}
}

func TestHalfOpenIgnoredReleasesProbeSlot(t *testing.T) {
	clock := newFakeClock()
	b := New(testCfg, clock)
	openIt(t, b)
	clock.Advance(testCfg.OpenDuration)

	p1, _ := b.Allow()
	p1(Ignored) // for example the client cancelled the probe

	_, ok1 := b.Allow()
	_, ok2 := b.Allow()
	if !ok1 || !ok2 {
		t.Errorf("probes admitted = %v, %v, want both (the slot was given back)", ok1, ok2)
	}
	if _, ok := b.Allow(); ok {
		t.Error("third probe admitted, want at most MaxProbes")
	}
}

func TestStaleResultIsIgnored(t *testing.T) {
	clock := newFakeClock()
	b := New(testCfg, clock)

	slow, ok := b.Allow() // admitted while closed, still running
	if !ok {
		t.Fatal("Allow rejected on a closed breaker")
	}
	openIt(t, b)
	clock.Advance(testCfg.OpenDuration)
	p1, _ := b.Allow()
	wantState(t, b, HalfOpen)

	slow(Failure) // belongs to an earlier generation, must not reopen the breaker
	wantState(t, b, HalfOpen)

	p2, _ := b.Allow()
	p1(Success)
	p2(Success)
	wantState(t, b, Closed)
}

func TestDoneIsIdempotent(t *testing.T) {
	b := New(Config{FailureThreshold: 2, OpenDuration: time.Second, MaxProbes: 1}, newFakeClock())
	done, _ := b.Allow()
	done(Failure)
	done(Failure) // a second report for the same request must not count
	wantState(t, b, Closed)
}

func TestHalfOpenAdmitsAtMostNConcurrently(t *testing.T) {
	clock := newFakeClock()
	b := New(Config{FailureThreshold: 1, OpenDuration: time.Second, MaxProbes: 3}, clock)
	admit(t, b, Failure)
	clock.Advance(time.Second)

	var admitted atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, ok := b.Allow(); ok {
				admitted.Add(1)
			}
		}()
	}
	wg.Wait()

	if got := admitted.Load(); got != 3 {
		t.Errorf("admitted = %d, want exactly 3 (MaxProbes)", got)
	}
}
