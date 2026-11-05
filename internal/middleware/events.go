package middleware

import (
	"net/http"
	"time"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/events"
)

// Events publishes one summary event per finished request. It never blocks.
//
// Only bounded values leave the gateway: the route name from config, a normalised
// method, the status and the latency. No path, no client IP, no headers. Later the
// analyzer feeds numbers built from these events to an LLM, so no client-controlled
// string may travel in them.
func Events(p events.Publisher) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(sw, r)
			p.Publish(events.Event{
				Timestamp: start,
				Route:     routeLabel(r.Context()),
				Method:    methodLabel(r.Method),
				Status:    sw.status,
				Latency:   time.Since(start),
			})
		})
	}
}
