package middleware

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/ratelimit"
)

type fakeLimiter struct {
	allowed    bool
	retryAfter time.Duration
	gotKey     string
	gotLimit   ratelimit.Limit
}

func (f *fakeLimiter) Allow(key string, lim ratelimit.Limit) (bool, time.Duration) {
	f.gotKey, f.gotLimit = key, lim
	return f.allowed, f.retryAfter
}

var testLimit = ratelimit.Limit{Rate: 5, Burst: 10}

func serveFrom(h http.Handler, path, remoteAddr string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.RemoteAddr = remoteAddr
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestRateLimitAllowed(t *testing.T) {
	fl := &fakeLimiter{allowed: true}
	called := false
	h := Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { called = true }),
		ResolveRoute(testRouter()), RateLimit(fl, testLimit))

	rec := serveFrom(h, "/orders/1", "1.2.3.4:5555")

	if !called || rec.Code != http.StatusOK {
		t.Errorf("called = %v status = %d, want the next handler called with 200", called, rec.Code)
	}
	if fl.gotLimit != testLimit {
		t.Errorf("limiter got %+v, want %+v", fl.gotLimit, testLimit)
	}
}

func TestRateLimitRejected(t *testing.T) {
	fl := &fakeLimiter{allowed: false, retryAfter: 1200 * time.Millisecond}
	called := false
	h := Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { called = true }),
		ResolveRoute(testRouter()), RateLimit(fl, testLimit))

	rec := serveFrom(h, "/orders/1", "1.2.3.4:5555")

	if called {
		t.Error("next handler was called, want it skipped")
	}
	if rec.Code != http.StatusTooManyRequests {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusTooManyRequests)
	}
	if got := rec.Header().Get("Retry-After"); got != "2" {
		t.Errorf("Retry-After = %q, want %q (1.2s rounded up)", got, "2")
	}
}

func TestRateLimitKey(t *testing.T) {
	tests := []struct {
		name, path, remote, wantKey string
	}{
		{"matched route", "/orders/1", "1.2.3.4:5555", "orders|1.2.3.4"},
		{"unmatched route", "/unknown", "1.2.3.4:5555", "unmatched|1.2.3.4"},
		{"ipv6", "/orders/1", "[2001:db8::1]:4000", "orders|2001:db8::1"},
		{"remote without port", "/orders/1", "9.9.9.9", "orders|9.9.9.9"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fl := &fakeLimiter{allowed: true}
			h := Chain(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}),
				ResolveRoute(testRouter()), RateLimit(fl, testLimit))
			serveFrom(h, tt.path, tt.remote)

			if fl.gotKey != tt.wantKey {
				t.Errorf("key = %q, want %q", fl.gotKey, tt.wantKey)
			}
		})
	}
}

func TestRateLimitIgnoresForwardedFor(t *testing.T) {
	fl := &fakeLimiter{allowed: true}
	h := Chain(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}),
		ResolveRoute(testRouter()), RateLimit(fl, testLimit))

	req := httptest.NewRequest(http.MethodGet, "/orders/1", nil)
	req.RemoteAddr = "1.2.3.4:5555"
	req.Header.Set("X-Forwarded-For", "5.6.7.8")
	h.ServeHTTP(httptest.NewRecorder(), req)

	if fl.gotKey != "orders|1.2.3.4" {
		t.Errorf("key = %q, want it built from the connection address only", fl.gotKey)
	}
}

func TestRateLimitedRequestIsLogged(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	fl := &fakeLimiter{allowed: false, retryAfter: time.Second}
	h := Chain(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}),
		RequestID, ResolveRoute(testRouter()), Logging(logger), RateLimit(fl, testLimit))

	serveFrom(h, "/orders/1", "1.2.3.4:5555")

	for _, want := range []string{"status=429", "route=orders"} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("log %q does not contain %q", buf.String(), want)
		}
	}
}

func TestRetryAfterSeconds(t *testing.T) {
	tests := []struct {
		d    time.Duration
		want int
	}{
		{0, 1},
		{time.Millisecond, 1},
		{time.Second, 1},
		{1001 * time.Millisecond, 2},
		{2 * time.Second, 2},
	}
	for _, tt := range tests {
		if got := retryAfterSeconds(tt.d); got != tt.want {
			t.Errorf("retryAfterSeconds(%v) = %d, want %d", tt.d, got, tt.want)
		}
	}
}
func TestRateLimitFuncUsesPerRouteLimit(t *testing.T) {
	base := ratelimit.Limit{Rate: 100, Burst: 100}
	tight := ratelimit.Limit{Rate: 5, Burst: 5}
	limitFor := func(route string) ratelimit.Limit {
		if route == "orders" {
			return tight
		}
		return base
	}
	fl := &fakeLimiter{allowed: true}
	h := Chain(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}),
		ResolveRoute(testRouter()), RateLimitFunc(fl, limitFor))

	serveFrom(h, "/orders/1", "1.2.3.4:5555")
	if fl.gotLimit != tight {
		t.Errorf("orders: limit = %+v, want the tightened %+v", fl.gotLimit, tight)
	}
	serveFrom(h, "/unknown", "1.2.3.4:5555")
	if fl.gotLimit != base {
		t.Errorf("unmatched: limit = %+v, want the base %+v", fl.gotLimit, base)
	}
}
