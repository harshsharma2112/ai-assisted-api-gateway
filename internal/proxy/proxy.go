package proxy

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"time"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/config"
	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/middleware"
)

// statusClientClosedRequest is a nginx-style code for "the client went away".
const statusClientClosedRequest = 499

// Options tunes the proxy. Zero values mean defaults.
type Options struct {
	ResponseHeaderTimeout time.Duration
}

// New builds a handler that forwards requests to the upstream of the route
// found in the request context (set by middleware.ResolveRoute).
// With no route in the context it answers 404.
func New(routes []config.Route, opts Options) (http.Handler, error) {
	if opts.ResponseHeaderTimeout <= 0 {
		opts.ResponseHeaderTimeout = 10 * time.Second
	}

	proxies := make(map[string]*httputil.ReverseProxy, len(routes))
	for _, rt := range routes {
		target, err := url.Parse(rt.Upstream)
		if err != nil {
			return nil, fmt.Errorf("route %q: %w", rt.Name, err)
		}
		proxies[rt.Name] = newReverseProxy(target, opts)
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		route, ok := middleware.RouteFromContext(r.Context())
		if !ok {
			http.NotFound(w, r)
			return
		}
		p, ok := proxies[route.Name]
		if !ok {
			http.NotFound(w, r)
			return
		}
		p.ServeHTTP(w, r)
	}), nil
}

func newReverseProxy(target *url.URL, opts Options) *httputil.ReverseProxy {
	transport := &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 3 * time.Second}).DialContext,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: opts.ResponseHeaderTimeout,
		IdleConnTimeout:       90 * time.Second,
		MaxIdleConnsPerHost:   100,
	}
	return &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(target)
			pr.SetXForwarded()
		},
		Transport:    transport,
		ErrorHandler: handleError,
	}
}

// handleError maps a failed upstream call to the right status code.
func handleError(w http.ResponseWriter, r *http.Request, err error) {
	var netErr net.Error
	switch {
	case errors.Is(err, context.Canceled):
		// The client gave up. This is not an upstream failure.
		w.WriteHeader(statusClientClosedRequest)
	case errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()):
		http.Error(w, "upstream timeout", http.StatusGatewayTimeout)
	default:
		http.Error(w, "bad gateway", http.StatusBadGateway)
	}
}
