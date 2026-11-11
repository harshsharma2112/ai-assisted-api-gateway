package middleware

import (
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/ratelimit"
)

// RateLimit applies one fixed limit to every route.
func RateLimit(l ratelimit.Limiter, lim ratelimit.Limit) Middleware {
	return RateLimitFunc(l, func(string) ratelimit.Limit { return lim })
}

// RateLimitFunc rejects requests over the limit with 429 and a Retry-After header. The
// limit is looked up per request by route name, which lets a mitigation tighten one
// route. The key is route name plus client IP, so each client gets its own allowance on
// each route. Unmatched paths share an "unmatched" allowance per client.
func RateLimitFunc(l ratelimit.Limiter, limitFor func(route string) ratelimit.Limit) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			route := routeLabel(r.Context())
			allowed, retryAfter := l.Allow(route+"|"+clientIP(r), limitFor(route))
			if !allowed {
				w.Header().Set("Retry-After", strconv.Itoa(retryAfterSeconds(retryAfter)))
				http.Error(w, "too many requests", http.StatusTooManyRequests)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// clientIP returns the IP of the directly connected peer. X-Forwarded-For is
// deliberately ignored: any client can set it to dodge the limit.
func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// retryAfterSeconds rounds up to whole seconds, with a minimum of 1.
func retryAfterSeconds(d time.Duration) int {
	s := int((d + time.Second - 1) / time.Second)
	if s < 1 {
		return 1
	}
	return s
}
