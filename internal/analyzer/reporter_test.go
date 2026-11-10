package analyzer

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/llm"
)

var t0 = time.Unix(2_000_000, 0)

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

type putRecord struct {
	v   Verdict
	ttl time.Duration
}

type fakeStore struct {
	mu     sync.Mutex
	puts   []putRecord
	err    error
	signal chan struct{}
	waited int
}

func newFakeStore() *fakeStore { return &fakeStore{signal: make(chan struct{}, 100)} }

func (f *fakeStore) Put(ctx context.Context, v Verdict, ttl time.Duration) error {
	f.mu.Lock()
	f.puts = append(f.puts, putRecord{v, ttl})
	err := f.err
	f.mu.Unlock()
	f.signal <- struct{}{}
	return err
}

func (f *fakeStore) all() []putRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]putRecord(nil), f.puts...)
}

// waitPuts blocks until the store has received n puts in total.
func (f *fakeStore) waitPuts(t *testing.T, n int) {
	t.Helper()
	for f.waited < n {
		select {
		case <-f.signal:
			f.waited++
		case <-time.After(2 * time.Second):
			t.Fatalf("the store received %d puts, want %d", len(f.all()), n)
		}
	}
}

type fakeExplainer struct {
	entered chan llm.Input
	gate    chan struct{} // when non-nil, each call waits for one receive (or for ctx)
	err     error

	mu    sync.Mutex
	calls int
}

func newFakeExplainer(gated bool) *fakeExplainer {
	f := &fakeExplainer{entered: make(chan llm.Input, 10)}
	if gated {
		f.gate = make(chan struct{})
	}
	return f
}

func (f *fakeExplainer) Explain(ctx context.Context, in llm.Input) (llm.Explanation, error) {
	f.mu.Lock()
	f.calls++
	n := f.calls
	f.mu.Unlock()
	f.entered <- in
	if f.gate != nil {
		select {
		case <-f.gate:
		case <-ctx.Done():
			return llm.Explanation{}, ctx.Err()
		}
	}
	if f.err != nil {
		return llm.Explanation{}, f.err
	}
	return llm.Explanation{Severity: "high", LikelyCause: fmt.Sprintf("call %d", n), SuggestedAction: "check"}, nil
}

func (f *fakeExplainer) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *fakeExplainer) waitEntered(t *testing.T) llm.Input {
	t.Helper()
	select {
	case in := <-f.entered:
		return in
	case <-time.After(2 * time.Second):
		t.Fatal("the explainer was never called")
		return llm.Input{}
	}
}

func newReporter(t *testing.T, store VerdictStore, ex llm.Explainer, clk *clock, opts ...func(*ReporterConfig)) *Reporter {
	t.Helper()
	cfg := ReporterConfig{
		Store: store, Explainer: ex, TTL: time.Minute, WindowSeconds: 30,
		Workers: 1, QueueSize: 4, ExplainTimeout: 5 * time.Second, StoreTimeout: time.Second, Now: clk.Now,
	}
	for _, o := range opts {
		o(&cfg)
	}
	r := NewReporter(cfg)
	t.Cleanup(func() { closeReporter(t, r) })
	return r
}

func closeReporter(t *testing.T, r *Reporter) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := r.Close(ctx); err != nil {
		t.Errorf("Close() error: %v", err)
	}
}

func flagged(route string, rate float64) WindowResult {
	return WindowResult{
		Stats:  WindowStats{Route: route, Total: 100, Errors: int(rate * 100), Latency: make([]int, len(latencyBoundsMs)+1)},
		Result: Result{Route: route, Flagged: true, ErrorRate: rate, Baseline: 0.02, Reason: "error rate above baseline"},
	}
}

func TestFlaggedWindowWritesVerdictImmediately(t *testing.T) {
	clk := &clock{t: t0}
	store := newFakeStore()
	r := newReporter(t, store, nil, clk)

	r.Handle(context.Background(), []WindowResult{flagged("orders", 0.4)})

	puts := store.all()
	if len(puts) != 1 {
		t.Fatalf("puts = %d, want 1", len(puts))
	}
	v, ttl := puts[0].v, puts[0].ttl
	if v.Route != "orders" || v.Level != LevelElevated || v.Reason != "error rate above baseline" {
		t.Errorf("verdict = %+v, want route orders, level elevated and the detector's reason", v)
	}
	if v.ErrorRate != 0.4 || v.Baseline != 0.02 {
		t.Errorf("verdict rates = %v / %v, want 0.4 / 0.02", v.ErrorRate, v.Baseline)
	}
	if !v.Created.Equal(t0) || !v.ExpiresAt.Equal(t0.Add(time.Minute)) || ttl != time.Minute {
		t.Errorf("created %v expires %v ttl %v, want %v, %v, 1m", v.Created, v.ExpiresAt, ttl, t0, t0.Add(time.Minute))
	}
	if v.Explanation != nil {
		t.Error("verdict has an explanation, want none without an explainer")
	}
}

func TestUnflaggedWindowWritesNothing(t *testing.T) {
	clk := &clock{t: t0}
	store := newFakeStore()
	ex := newFakeExplainer(false)
	r := newReporter(t, store, ex, clk)

	r.Handle(context.Background(), []WindowResult{{
		Stats:  WindowStats{Route: "orders", Total: 100},
		Result: Result{Route: "orders", Flagged: false},
	}})
	closeReporter(t, r)

	if got := len(store.all()); got != 0 {
		t.Errorf("puts = %d, want 0 for a normal window", got)
	}
	if got := ex.callCount(); got != 0 {
		t.Errorf("explainer calls = %d, want 0", got)
	}
}

func TestExplanationIsAttachedLater(t *testing.T) {
	clk := &clock{t: t0}
	store := newFakeStore()
	ex := newFakeExplainer(true)
	r := newReporter(t, store, ex, clk)

	r.Handle(context.Background(), []WindowResult{flagged("orders", 0.4)})
	if got := len(store.all()); got != 1 {
		t.Fatalf("puts = %d, want the verdict stored before any explanation arrives", got)
	}

	in := ex.waitEntered(t)
	if in.Route != "orders" || in.Total != 100 || in.Errors != 40 || in.ErrorRate != 0.4 ||
		in.WindowSeconds != 30 || in.Reason != "error rate above baseline" {
		t.Errorf("explainer input = %+v, want the window's numbers", in)
	}

	clk.Advance(10 * time.Second)
	ex.gate <- struct{}{}
	store.waitPuts(t, 2)

	puts := store.all()
	second := puts[1]
	if second.v.Explanation == nil || second.v.Explanation.LikelyCause != "call 1" {
		t.Fatalf("second put = %+v, want the verdict with the explanation", second.v)
	}
	if second.ttl != 50*time.Second {
		t.Errorf("ttl = %v, want 50s: the explanation must not extend the verdict's life", second.ttl)
	}
	if !second.v.ExpiresAt.Equal(puts[0].v.ExpiresAt) {
		t.Errorf("expiry moved from %v to %v", puts[0].v.ExpiresAt, second.v.ExpiresAt)
	}
}

func TestHandleDoesNotWaitForSlowExplainer(t *testing.T) {
	clk := &clock{t: t0}
	store := newFakeStore()
	ex := newFakeExplainer(true) // never released
	r := newReporter(t, store, ex, clk)

	returned := make(chan struct{})
	go func() {
		r.Handle(context.Background(), []WindowResult{flagged("orders", 0.4)})
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("Handle blocked while the explainer was stuck")
	}
}

func TestStaleExplanationIsDropped(t *testing.T) {
	clk := &clock{t: t0}
	store := newFakeStore()
	ex := newFakeExplainer(true)
	r := newReporter(t, store, ex, clk)
	ctx := context.Background()

	r.Handle(ctx, []WindowResult{flagged("orders", 0.4)}) // verdict 1
	ex.waitEntered(t)                                     // the worker is explaining verdict 1
	clk.Advance(5 * time.Second)
	r.Handle(ctx, []WindowResult{flagged("orders", 0.5)}) // verdict 2, queued
	store.waitPuts(t, 2)

	ex.gate <- struct{}{} // explanation 1 arrives, but verdict 2 exists: dropped
	ex.waitEntered(t)     // the worker moved on to verdict 2
	ex.gate <- struct{}{}
	store.waitPuts(t, 3)
	closeReporter(t, r)

	puts := store.all()
	if len(puts) != 3 {
		t.Fatalf("puts = %d, want 3 (two verdicts and one explanation)", len(puts))
	}
	last := puts[2].v
	if last.Explanation == nil || last.Explanation.LikelyCause != "call 2" || last.ErrorRate != 0.5 {
		t.Errorf("last put = %+v, want the explanation for the newer verdict only", last)
	}
}

func TestExplainerErrorKeepsVerdict(t *testing.T) {
	clk := &clock{t: t0}
	store := newFakeStore()
	ex := newFakeExplainer(false)
	ex.err = errors.New("llm down")
	r := newReporter(t, store, ex, clk)

	r.Handle(context.Background(), []WindowResult{flagged("orders", 0.4)})
	ex.waitEntered(t)
	closeReporter(t, r)

	puts := store.all()
	if len(puts) != 1 || puts[0].v.Explanation != nil {
		t.Errorf("puts = %+v, want exactly the verdict without an explanation", puts)
	}
}

func TestQueueFullSkipsExplanationButKeepsVerdict(t *testing.T) {
	clk := &clock{t: t0}
	store := newFakeStore()
	ex := newFakeExplainer(true)
	r := newReporter(t, store, ex, clk, func(c *ReporterConfig) { c.Workers = 1; c.QueueSize = 1 })
	ctx := context.Background()

	r.Handle(ctx, []WindowResult{flagged("a", 0.4)})
	ex.waitEntered(t)                                // the worker holds job a
	r.Handle(ctx, []WindowResult{flagged("b", 0.4)}) // queued
	r.Handle(ctx, []WindowResult{flagged("c", 0.4)}) // the queue is full: no explanation
	store.waitPuts(t, 3)                             // all three verdicts are stored

	ex.gate <- struct{}{}
	ex.waitEntered(t)
	ex.gate <- struct{}{}
	store.waitPuts(t, 5)
	closeReporter(t, r)

	explained := map[string]bool{}
	for _, p := range store.all() {
		if p.v.Explanation != nil {
			explained[p.v.Route] = true
		}
	}
	if !explained["a"] || !explained["b"] || explained["c"] || len(explained) != 2 {
		t.Errorf("explained routes = %v, want a and b only", explained)
	}
}

func TestStoreFailureSkipsExplanation(t *testing.T) {
	clk := &clock{t: t0}
	store := newFakeStore()
	store.err = errors.New("store down")
	ex := newFakeExplainer(false)
	r := newReporter(t, store, ex, clk)

	r.Handle(context.Background(), []WindowResult{flagged("orders", 0.4)})
	closeReporter(t, r)

	if got := ex.callCount(); got != 0 {
		t.Errorf("explainer calls = %d, want 0: do not spend model budget when the verdict was not stored", got)
	}
}

func TestExpiredVerdictGetsNoExplanation(t *testing.T) {
	clk := &clock{t: t0}
	store := newFakeStore()
	ex := newFakeExplainer(true)
	r := newReporter(t, store, ex, clk)

	r.Handle(context.Background(), []WindowResult{flagged("orders", 0.4)})
	ex.waitEntered(t)
	clk.Advance(2 * time.Minute) // longer than the TTL
	ex.gate <- struct{}{}
	closeReporter(t, r)

	if got := len(store.all()); got != 1 {
		t.Errorf("puts = %d, want 1: an explanation must not bring an expired verdict back", got)
	}
}

func TestCloseInterruptsRunningExplanation(t *testing.T) {
	clk := &clock{t: t0}
	store := newFakeStore()
	ex := newFakeExplainer(true) // blocks until its context ends
	r := newReporter(t, store, ex, clk)

	r.Handle(context.Background(), []WindowResult{flagged("orders", 0.4)})
	ex.waitEntered(t)

	closeReporter(t, r) // must return even though the explainer is stuck
}

func TestMultiStoreWritesToAllAndJoinsErrors(t *testing.T) {
	failing := newFakeStore()
	failing.err = errors.New("redis down")
	healthy := newFakeStore()
	m := MultiStore{failing, healthy}

	err := m.Put(context.Background(), Verdict{Route: "orders", Level: LevelElevated}, time.Minute)

	if err == nil || !errors.Is(err, failing.err) {
		t.Errorf("Put() error = %v, want it to wrap the failing store's error", err)
	}
	if len(healthy.all()) != 1 {
		t.Errorf("healthy store puts = %d, want 1: one failing store must not stop the others", len(healthy.all()))
	}
	if len(failing.all()) != 1 {
		t.Errorf("failing store puts = %d, want 1", len(failing.all()))
	}
}
