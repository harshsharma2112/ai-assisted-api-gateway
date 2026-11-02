package middleware

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/config"
	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/router"
)

func testRouter() *router.Router {
	return router.New([]config.Route{
		{Name: "orders", PathPrefix: "/orders", Upstream: "http://localhost:9001"},
	})
}

func TestResolveRoute(t *testing.T) {
	tests := []struct {
		name      string
		path      string
		wantRoute string
		wantOK    bool
	}{
		{"matched", "/orders/42", "orders", true},
		{"unmatched", "/unknown", "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var (
				called   bool
				gotRoute config.Route
				gotOK    bool
			)
			h := ResolveRoute(testRouter())(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				called = true
				gotRoute, gotOK = RouteFromContext(r.Context())
			}))
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, tt.path, nil))

			if !called {
				t.Fatal("next handler was not called")
			}
			if gotOK != tt.wantOK || gotRoute.Name != tt.wantRoute {
				t.Errorf("route = %q ok = %v, want %q ok = %v", gotRoute.Name, gotOK, tt.wantRoute, tt.wantOK)
			}
		})
	}
}

func TestLoggingIncludesRoute(t *testing.T) {
	tests := []struct{ path, want string }{
		{"/orders/1", "route=orders"},
		{"/unknown", "route=unmatched"},
	}
	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			var buf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&buf, nil))
			h := Chain(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}),
				RequestID, ResolveRoute(testRouter()), Logging(logger))
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, tt.path, nil))

			if !strings.Contains(buf.String(), tt.want) {
				t.Errorf("log %q does not contain %q", buf.String(), tt.want)
			}
		})
	}
}
