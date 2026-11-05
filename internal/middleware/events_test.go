package middleware

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/events"
)

type fakePublisher struct{ got []events.Event }

func (f *fakePublisher) Publish(e events.Event)      { f.got = append(f.got, e) }
func (f *fakePublisher) Close(context.Context) error { return nil }

func TestEventsMiddleware(t *testing.T) {
	tests := []struct {
		name       string
		method     string
		path       string
		status     int
		wantRoute  string
		wantMethod string
		wantStatus int
	}{
		{"matched route", "GET", "/orders/1", 200, "orders", "GET", 200},
		{"unmatched route", "GET", "/unknown", 404, "unmatched", "GET", 404},
		{"upstream failure", "POST", "/orders/1", 502, "orders", "POST", 502},
		{"unusual method is normalised", "FOO", "/orders/1", 200, "orders", "other", 200},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fp := &fakePublisher{}
			h := Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tt.status)
			}), ResolveRoute(testRouter()), Events(fp))
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(tt.method, tt.path, nil))

			if len(fp.got) != 1 {
				t.Fatalf("published %d events, want exactly 1", len(fp.got))
			}
			e := fp.got[0]
			if e.Route != tt.wantRoute || e.Method != tt.wantMethod || e.Status != tt.wantStatus {
				t.Errorf("event = {route %q method %q status %d}, want {route %q method %q status %d}",
					e.Route, e.Method, e.Status, tt.wantRoute, tt.wantMethod, tt.wantStatus)
			}
			if e.Timestamp.IsZero() {
				t.Error("event has no timestamp")
			}
			if e.Latency < 0 {
				t.Errorf("latency = %v, want >= 0", e.Latency)
			}
		})
	}
}

func TestEventsImplicitOK(t *testing.T) {
	fp := &fakePublisher{}
	h := Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}),
		ResolveRoute(testRouter()), Events(fp))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/orders/1", nil))

	if len(fp.got) != 1 || fp.got[0].Status != 200 {
		t.Errorf("events = %+v, want one event with status 200", fp.got)
	}
}
