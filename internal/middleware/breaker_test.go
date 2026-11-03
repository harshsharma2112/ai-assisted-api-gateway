package middleware

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/breaker"
	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/config"
	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/router"
)

type stubClock struct {
	mu sync.Mutex
	t  time.Time
}

func newStubClock() *stubClock { return &stubClock{t: time.Unix(1_000_000, 0)} }

func (c *stubClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *stubClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

var twoRoutes = []config.Route{
	{Name: "orders", PathPrefix: "/orders", Upstream: "http://localhost:9001"},
	{Name: "users", PathPrefix: "/users", Upstream: "http://localhost:9002"},
}

var cbCfg = breaker.Config{FailureThreshold: 2, OpenDuration: 10 * time.Second, MaxProbes: 1}

// upstream is a fake backend handler whose status can change between requests.
type upstream struct{ status, calls int }

func (u *upstream) handler(brs *Breakers) http.Handler {
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.calls++
		w.WriteHeader(u.status)
	})
	return Chain(inner, ResolveRoute(router.New(twoRoutes)), CircuitBreaker(brs))
}

func get(h http.Handler, path string) int {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec.Code
}

func TestCircuitBreakerOpensAfterFailures(t *testing.T) {
	u := &upstream{status: http.StatusBadGateway}
	h := u.handler(NewBreakers(twoRoutes, cbCfg, newStubClock()))

	for i := 0; i < 2; i++ {
		if code := get(h, "/orders/1"); code != http.StatusBadGateway {
			t.Fatalf("request %d: status = %d, want 502", i+1, code)
		}
	}
	if code := get(h, "/orders/1"); code != http.StatusServiceUnavailable {
		t.Errorf("third request: status = %d, want 503 (breaker open)", code)
	}
	if u.calls != 2 {
		t.Errorf("upstream calls = %d, want 2 (the open breaker must not call it)", u.calls)
	}
}

func TestCircuitBreakerIgnoresClientErrors(t *testing.T) {
	u := &upstream{status: http.StatusNotFound}
	h := u.handler(NewBreakers(twoRoutes, cbCfg, newStubClock()))

	for i := 0; i < 5; i++ {
		if code := get(h, "/orders/1"); code != http.StatusNotFound {
			t.Fatalf("request %d: status = %d, want 404 (4xx never opens the breaker)", i+1, code)
		}
	}
}

func TestCircuitBreakerIgnoresCancelledRequests(t *testing.T) {
	u := &upstream{status: 499}
	h := u.handler(NewBreakers(twoRoutes, cbCfg, newStubClock()))

	for i := 0; i < 5; i++ {
		if code := get(h, "/orders/1"); code != 499 {
			t.Fatalf("request %d: status = %d, want 499 (cancels never open the breaker)", i+1, code)
		}
	}
}

func TestCircuitBreakerPerRoute(t *testing.T) {
	u := &upstream{status: http.StatusBadGateway}
	h := u.handler(NewBreakers(twoRoutes, cbCfg, newStubClock()))

	get(h, "/orders/1")
	get(h, "/orders/1") // orders is now open

	if code := get(h, "/orders/1"); code != http.StatusServiceUnavailable {
		t.Errorf("orders: status = %d, want 503", code)
	}
	if code := get(h, "/users/1"); code != http.StatusBadGateway {
		t.Errorf("users: status = %d, want 502 (its own breaker is still closed)", code)
	}
}

func TestCircuitBreakerUnmatchedPassesThrough(t *testing.T) {
	u := &upstream{status: http.StatusBadGateway}
	h := u.handler(NewBreakers(twoRoutes, cbCfg, newStubClock()))

	for i := 0; i < 5; i++ {
		if code := get(h, "/unknown"); code != http.StatusBadGateway {
			t.Fatalf("request %d: status = %d, want 502 (no breaker for unmatched paths)", i+1, code)
		}
	}
	if u.calls != 5 {
		t.Errorf("calls = %d, want 5", u.calls)
	}
}

func TestCircuitBreakerRecovers(t *testing.T) {
	clock := newStubClock()
	u := &upstream{status: http.StatusBadGateway}
	h := u.handler(NewBreakers(twoRoutes, cbCfg, clock))

	get(h, "/orders/1")
	get(h, "/orders/1")
	if code := get(h, "/orders/1"); code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503 while open", code)
	}

	clock.Advance(10 * time.Second)
	u.status = http.StatusOK // the upstream has recovered

	if code := get(h, "/orders/1"); code != http.StatusOK {
		t.Errorf("probe: status = %d, want 200", code)
	}
	if code := get(h, "/orders/1"); code != http.StatusOK {
		t.Errorf("after recovery: status = %d, want 200 (closed again)", code)
	}
	if u.calls != 4 {
		t.Errorf("upstream calls = %d, want 4 (2 failures, 1 probe, 1 normal)", u.calls)
	}
}

func TestCircuitBreakerPanicCountsAsFailure(t *testing.T) {
	cfg := breaker.Config{FailureThreshold: 1, OpenDuration: time.Minute, MaxProbes: 1}
	h := Chain(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("boom") }),
		ResolveRoute(router.New(twoRoutes)), CircuitBreaker(NewBreakers(twoRoutes, cfg, newStubClock())))

	func() {
		defer func() { _ = recover() }()
		get(h, "/orders/1")
	}()

	if code := get(h, "/orders/1"); code != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503 (the panic must count as a failure)", code)
	}
}

func TestOutcomeForStatus(t *testing.T) {
	tests := []struct {
		status int
		want   breaker.Outcome
	}{
		{200, breaker.Success},
		{404, breaker.Success},
		{429, breaker.Success},
		{499, breaker.Ignored},
		{500, breaker.Failure},
		{502, breaker.Failure},
		{504, breaker.Failure},
	}
	for _, tt := range tests {
		if got := outcomeForStatus(tt.status); got != tt.want {
			t.Errorf("outcomeForStatus(%d) = %v, want %v", tt.status, got, tt.want)
		}
	}
}

func TestCircuitBreakerStateMetric(t *testing.T) {
	brs := NewBreakers(twoRoutes, cbCfg, newStubClock())
	reg := prometheus.NewRegistry()
	brs.RegisterMetrics(reg)

	u := &upstream{status: http.StatusBadGateway}
	h := u.handler(brs)
	get(h, "/orders/1")
	get(h, "/orders/1") // orders opens

	want := `
# HELP circuit_breaker_state Circuit breaker state per route: 0 closed, 1 open, 2 half-open.
# TYPE circuit_breaker_state gauge
circuit_breaker_state{route="orders"} 1
circuit_breaker_state{route="users"} 0
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(want), "circuit_breaker_state"); err != nil {
		t.Error(err)
	}
}
