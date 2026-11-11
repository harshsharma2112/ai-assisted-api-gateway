package mitigation

import (
	"math"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/ratelimit"
)

// Policy says how far an elevated verdict may tighten a route's limit.
type Policy struct {
	Factor   float64 // 0 < Factor < 1; the limit is multiplied by it
	MinRate  float64 // the tightened rate never goes below this
	MinBurst int     // the tightened burst never goes below this
}

// Effective returns the limit that applies while a route has an elevated verdict:
// base times Factor, never below the floors, and never above base. An invalid policy
// changes nothing.
func Effective(base ratelimit.Limit, p Policy) ratelimit.Limit {
	if !(p.Factor > 0 && p.Factor < 1) {
		return base
	}
	rate := math.Max(p.MinRate, base.Rate*p.Factor)
	rate = math.Min(rate, base.Rate)

	burst := int(math.Floor(float64(base.Burst) * p.Factor))
	if burst < p.MinBurst {
		burst = p.MinBurst
	}
	if burst > base.Burst {
		burst = base.Burst
	}
	if burst < 1 {
		burst = 1
	}
	return ratelimit.Limit{Rate: rate, Burst: burst}
}

// Activity tells whether a route currently has an elevated verdict. *Refresher implements it.
type Activity interface {
	Active(route string) bool
}

var _ Activity = (*Refresher)(nil)

// Mitigator picks the rate limit for a route.
type Mitigator struct {
	base  ratelimit.Limit
	tight ratelimit.Limit
	src   Activity
}

// NewMitigator returns a Mitigator. The tightened limit is computed once. A nil src
// means no route is ever tightened.
func NewMitigator(base ratelimit.Limit, p Policy, src Activity) *Mitigator {
	return &Mitigator{base: base, tight: Effective(base, p), src: src}
}

// LimitFor returns the limit for route: the tightened one while it has an elevated verdict.
func (m *Mitigator) LimitFor(route string) ratelimit.Limit {
	if m.src != nil && m.src.Active(route) {
		return m.tight
	}
	return m.base
}

// RegisterMetrics exposes mitigation_active{route}: 1 while the route's limit is tightened.
// The value is read when Prometheus scrapes, so no hook is needed on changes.
func RegisterMetrics(reg prometheus.Registerer, routes []string, active func(route string) bool) {
	for _, name := range routes {
		route := name
		reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name:        "mitigation_active",
			Help:        "1 while the route's rate limit is tightened by an elevated verdict, else 0.",
			ConstLabels: prometheus.Labels{"route": route},
		}, func() float64 {
			if active(route) {
				return 1
			}
			return 0
		}))
	}
}
