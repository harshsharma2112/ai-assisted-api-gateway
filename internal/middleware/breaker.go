package middleware

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/breaker"
	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/config"
)

// statusClientClosedRequest is the code the proxy writes when the client went away.
const statusClientClosedRequest = 499

// Breakers holds one circuit breaker per route. Each route has one upstream,
// so this is one breaker per upstream.
type Breakers struct {
	byRoute map[string]*breaker.Breaker
}

// NewBreakers creates a breaker for every route. A nil clock means the real clock.
func NewBreakers(routes []config.Route, cfg breaker.Config, clock breaker.Clock) *Breakers {
	m := make(map[string]*breaker.Breaker, len(routes))
	for _, rt := range routes {
		m[rt.Name] = breaker.New(cfg, clock)
	}
	return &Breakers{byRoute: m}
}

// RegisterMetrics exposes each breaker's state as circuit_breaker_state{route}.
// The value is read when Prometheus scrapes, so no hook is needed on transitions.
// Values: 0 closed, 1 open, 2 half-open. An open breaker is reported as open until
// the next request arrives after the open duration.
func (b *Breakers) RegisterMetrics(reg prometheus.Registerer) {
	for name, br := range b.byRoute {
		reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name:        "circuit_breaker_state",
			Help:        "Circuit breaker state per route: 0 closed, 1 open, 2 half-open.",
			ConstLabels: prometheus.Labels{"route": name},
		}, func() float64 { return float64(br.State()) }))
	}
}

// CircuitBreaker answers 503 at once when the route's breaker is open, and reports
// the outcome of every request it lets through. Requests with no matched route
// pass through untouched.
func CircuitBreaker(b *Breakers) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rt, ok := RouteFromContext(r.Context())
			if !ok {
				next.ServeHTTP(w, r)
				return
			}
			br, ok := b.byRoute[rt.Name]
			if !ok {
				next.ServeHTTP(w, r)
				return
			}

			done, allowed := br.Allow()
			if !allowed {
				http.Error(w, "service unavailable", http.StatusServiceUnavailable)
				return
			}

			sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
			completed := false
			defer func() {
				if !completed { // the handler panicked: count it, or a half-open probe slot would leak
					done(breaker.Failure)
				}
			}()
			next.ServeHTTP(sw, r)
			completed = true
			done(outcomeForStatus(sw.status))
		})
	}
}

// outcomeForStatus classifies a finished request for the breaker.
// 5xx counts as a failure; 4xx means the upstream answered correctly; a client
// cancel says nothing about the upstream's health.
func outcomeForStatus(status int) breaker.Outcome {
	switch {
	case status == statusClientClosedRequest:
		return breaker.Ignored
	case status >= 500:
		return breaker.Failure
	default:
		return breaker.Success
	}
}
