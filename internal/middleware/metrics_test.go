package middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func doRequest(m *Metrics, method, path string, status int) {
	h := Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(status)
	}), ResolveRoute(testRouter()), m.Middleware())
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(method, path, nil))
}

func TestMetricsCounterLabels(t *testing.T) {
	tests := []struct {
		name                       string
		method, path               string
		status                     int
		wantRoute, wantMethod, cls string
	}{
		{"matched get 200", "GET", "/orders/1", 200, "orders", "GET", "2xx"},
		{"matched post 502", "POST", "/orders/1", 502, "orders", "POST", "5xx"},
		{"unmatched 404", "GET", "/unknown", 404, "unmatched", "GET", "4xx"},
		{"unusual method is normalised", "FOO", "/orders/1", 200, "orders", "other", "2xx"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := NewMetrics(prometheus.NewRegistry())
			doRequest(m, tt.method, tt.path, tt.status)

			got := testutil.ToFloat64(m.requests.WithLabelValues(tt.wantRoute, tt.wantMethod, tt.cls))
			if got != 1 {
				t.Errorf("count for {%s %s %s} = %v, want 1", tt.wantRoute, tt.wantMethod, tt.cls, got)
			}
		})
	}
}

func TestMetricsDurationRecorded(t *testing.T) {
	m := NewMetrics(prometheus.NewRegistry())
	doRequest(m, "GET", "/orders/1", 200)

	if n := testutil.CollectAndCount(m.duration); n != 1 {
		t.Errorf("duration series = %d, want 1", n)
	}
}
