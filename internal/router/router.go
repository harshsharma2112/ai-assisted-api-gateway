package router

import (
	"cmp"
	"slices"
	"strings"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/config"
)

// Router picks the route that handles a request path.
type Router struct {
	routes []config.Route
}

// New builds a Router from the given routes. It sorts a copy, longest prefix first.
func New(routes []config.Route) *Router {
	sorted := slices.Clone(routes)
	slices.SortFunc(sorted, func(a, b config.Route) int {
		return cmp.Compare(len(b.PathPrefix), len(a.PathPrefix))
	})
	return &Router{routes: sorted}
}

// Match returns the route for path, and false if no route matches.
func (r *Router) Match(path string) (config.Route, bool) {
	for _, route := range r.routes {
		p := route.PathPrefix
		if !strings.HasPrefix(path, p) {
			continue
		}
		if len(path) == len(p) || path[len(p)] == '/' {
			return route, true
		}
	}
	return config.Route{}, false
}
