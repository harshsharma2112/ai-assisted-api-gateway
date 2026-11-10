package mitigation

import (
	"context"
	"errors"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/verdict"
)

var t0 = time.Unix(3_000_000, 0)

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

type fakeFetcher struct {
	mu        sync.Mutex
	verdicts  map[string]verdict.Verdict
	err       error
	block     bool
	gotRoutes []string
	called    chan struct{}
}

func newFetcher() *fakeFetcher {
	return &fakeFetcher{verdicts: map[string]verdict.Verdict{}, called: make(chan struct{}, 100)}
}

func (f *fakeFetcher) Fetch(ctx context.Context, routes []string) (map[string]verdict.Verdict, error) {
	f.mu.Lock()
	f.gotRoutes = append([]string(nil), routes...)
	err, block := f.err, f.block
	out := make(map[string]verdict.Verdict, len(f.verdicts))
	for k, v := range f.verdicts {
		out[k] = v
	}
	f.mu.Unlock()

	select {
	case f.called <- struct{}{}:
	default: // nobody is listening: a fetch must never block on the test's bookkeeping
	}
	if block {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (f *fakeFetcher) set(route, level string) {
	f.mu.Lock()
	f.verdicts[route] = verdict.Verdict{Route: route, Level: level, Reason: "error rate above baseline"}
	f.mu.Unlock()
}

func (f *fakeFetcher) remove(route string) {
	f.mu.Lock()
	delete(f.verdicts, route)
	f.mu.Unlock()
}

func (f *fakeFetcher) fail(err error) {
	f.mu.Lock()
	f.err = err
	f.mu.Unlock()
}

func newRefresher(f Fetcher, clk *clock, routes ...string) *Refresher {
	return New(Config{
		Fetcher: f, Routes: routes, MaxStaleness: 15 * time.Second,
		Timeout: time.Second, Now: clk.Now,
	})
}

func TestNothingActiveBeforeFirstRefresh(t *testing.T) {
	r := newRefresher(newFetcher(), &clock{t: t0}, "orders")
	if r.Active("orders") {
		t.Error("orders is active before any refresh, want inactive")
	}
}

func TestElevatedRouteIsActiveAfterRefresh(t *testing.T) {
	f := newFetcher()
	f.set("orders", verdict.LevelElevated)
	r := newRefresher(f, &clock{t: t0}, "orders", "users")

	if err := r.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh() error: %v", err)
	}
	if !r.Active("orders") {
		t.Error("orders is inactive, want active")
	}
	if r.Active("users") {
		t.Error("users is active, want inactive: it has no verdict")
	}
	v, ok := r.Verdict("orders")
	if !ok || v.Reason != "error rate above baseline" {
		t.Errorf("Verdict(orders) = %+v, %v, want the stored verdict", v, ok)
	}
}

func TestFetchesOnlyConfiguredRoutes(t *testing.T) {
	f := newFetcher()
	r := newRefresher(f, &clock{t: t0}, "orders", "users")
	if err := r.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if want := []string{"orders", "users"}; !reflect.DeepEqual(f.gotRoutes, want) {
		t.Errorf("fetched routes = %v, want %v", f.gotRoutes, want)
	}
}

func TestVerdictDisappearsWhenStoreDropsIt(t *testing.T) {
	f := newFetcher()
	f.set("orders", verdict.LevelElevated)
	r := newRefresher(f, &clock{t: t0}, "orders")
	r.Refresh(context.Background())
	if !r.Active("orders") {
		t.Fatal("orders is inactive, want active")
	}

	f.remove("orders") // Redis expired the key
	r.Refresh(context.Background())
	if r.Active("orders") {
		t.Error("orders is still active after the store dropped its verdict")
	}
}

func TestUnknownLevelIsIgnored(t *testing.T) {
	f := newFetcher()
	f.set("orders", "critical")
	r := newRefresher(f, &clock{t: t0}, "orders")
	r.Refresh(context.Background())

	if r.Active("orders") {
		t.Error("orders is active for an unknown level, want inactive: only elevated counts")
	}
}

func TestFailedRefreshKeepsSnapshotUntilStale(t *testing.T) {
	clk := &clock{t: t0}
	f := newFetcher()
	f.set("orders", verdict.LevelElevated)
	r := newRefresher(f, clk, "orders")
	if err := r.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}

	boom := errors.New("redis down")
	f.fail(boom)
	clk.Advance(15 * time.Second) // exactly MaxStaleness
	if err := r.Refresh(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("Refresh() error = %v, want %v", err, boom)
	}
	if !r.Active("orders") {
		t.Error("orders is inactive at exactly MaxStaleness, want the old snapshot still used")
	}

	clk.Advance(time.Nanosecond)
	if r.Active("orders") {
		t.Error("orders is still active past MaxStaleness, want the stale snapshot ignored")
	}
}

func TestFailureBeforeAnySuccessActivatesNothing(t *testing.T) {
	f := newFetcher()
	f.set("orders", verdict.LevelElevated)
	f.fail(errors.New("redis down"))
	r := newRefresher(f, &clock{t: t0}, "orders")

	if err := r.Refresh(context.Background()); err == nil {
		t.Fatal("Refresh() error = nil, want the failure")
	}
	if r.Active("orders") {
		t.Error("orders is active with no successful refresh, want inactive")
	}
}

func TestRecoversAfterFailure(t *testing.T) {
	clk := &clock{t: t0}
	f := newFetcher()
	f.set("orders", verdict.LevelElevated)
	r := newRefresher(f, clk, "orders")
	r.Refresh(context.Background())

	f.fail(errors.New("redis down"))
	clk.Advance(time.Minute)
	r.Refresh(context.Background())
	if r.Active("orders") {
		t.Fatal("orders is active on a stale snapshot, want inactive")
	}

	f.fail(nil)
	if err := r.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !r.Active("orders") {
		t.Error("orders is inactive after Redis came back, want active again")
	}
}

func TestRefreshTimesOut(t *testing.T) {
	f := newFetcher()
	f.block = true
	r := New(Config{Fetcher: f, Routes: []string{"orders"}, Timeout: 50 * time.Millisecond, Now: (&clock{t: t0}).Now})

	done := make(chan error, 1)
	go func() { done <- r.Refresh(context.Background()) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Refresh() error = %v, want %v", err, context.DeadlineExceeded)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Refresh did not return: a stuck Redis must not block the refresher forever")
	}
}

func TestConcurrentReadersDuringRefresh(t *testing.T) {
	f := newFetcher()
	r := newRefresher(f, &clock{t: t0}, "orders")

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					r.Active("orders")
					r.Verdict("orders")
				}
			}
		}()
	}
	for i := 0; i < 200; i++ {
		if i%2 == 0 {
			f.set("orders", verdict.LevelElevated)
		} else {
			f.remove("orders")
		}
		r.Refresh(context.Background())
	}
	close(stop)
	wg.Wait()
}

func waitGoroutines(t *testing.T, before int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= before {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Errorf("goroutines = %d, want %d or fewer", runtime.NumGoroutine(), before)
}

func TestRunRefreshesAtStartAndOnEachTick(t *testing.T) {
	before := runtime.NumGoroutine()
	f := newFetcher()
	r := newRefresher(f, &clock{t: t0}, "orders")
	tick := make(chan time.Time)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		r.Run(ctx, tick)
		close(done)
	}()

	wait := func(what string) {
		t.Helper()
		select {
		case <-f.called:
		case <-time.After(2 * time.Second):
			t.Fatalf("no fetch %s", what)
		}
	}
	wait("at the start")
	tick <- time.Now()
	wait("after the first tick")
	tick <- time.Now()
	wait("after the second tick")

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
	waitGoroutines(t, before)
}
