package middleware

import (
	"context"
	"net/http"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/config"
)

// Matcher picks the route for a request path. *router.Router satisfies it.
type Matcher interface {
	Match(path string) (config.Route, bool)
}

type routeKey struct{}

const unmatched = "unmatched"

// ResolveRoute matches the request path once and stores the route in the context.
// When nothing matches it still calls next, so logging and metrics see the request
// and the proxy can answer 404.
func ResolveRoute(m Matcher) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if rt, ok := m.Match(r.URL.Path); ok {
				r = r.WithContext(context.WithValue(r.Context(), routeKey{}, rt))
			}
			next.ServeHTTP(w, r)
		})
	}
}

// RouteFromContext returns the route stored by ResolveRoute.
func RouteFromContext(ctx context.Context) (config.Route, bool) {
	rt, ok := ctx.Value(routeKey{}).(config.Route)
	return rt, ok
}

// routeLabel is the route name for logs and metrics, or "unmatched".
// Route names come from validated config, so the label set stays small.
func routeLabel(ctx context.Context) string {
	if rt, ok := RouteFromContext(ctx); ok {
		return rt.Name
	}
	return unmatched
}
