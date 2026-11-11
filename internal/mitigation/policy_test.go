package mitigation

import (
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/ratelimit"
)

func TestEffective(t *testing.T) {
	tests := []struct {
		name string
		base ratelimit.Limit
		p    Policy
		want ratelimit.Limit
	}{
		{"scaled by the factor", ratelimit.Limit{Rate: 100, Burst: 100}, Policy{0.25, 5, 5}, ratelimit.Limit{Rate: 25, Burst: 25}},
		{"never below the floors", ratelimit.Limit{Rate: 100, Burst: 100}, Policy{0.01, 5, 5}, ratelimit.Limit{Rate: 5, Burst: 5}},
		{"burst is rounded down", ratelimit.Limit{Rate: 10, Burst: 7}, Policy{0.5, 1, 1}, ratelimit.Limit{Rate: 5, Burst: 3}},
		{"floors above the base never loosen it", ratelimit.Limit{Rate: 2, Burst: 2}, Policy{0.5, 5, 5}, ratelimit.Limit{Rate: 2, Burst: 2}},
		{"factor zero changes nothing", ratelimit.Limit{Rate: 100, Burst: 100}, Policy{0, 5, 5}, ratelimit.Limit{Rate: 100, Burst: 100}},
		{"factor one changes nothing", ratelimit.Limit{Rate: 100, Burst: 100}, Policy{1, 5, 5}, ratelimit.Limit{Rate: 100, Burst: 100}},
		{"factor above one never loosens", ratelimit.Limit{Rate: 100, Burst: 100}, Policy{1.5, 5, 5}, ratelimit.Limit{Rate: 100, Burst: 100}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Effective(tt.base, tt.p); got != tt.want {
				t.Errorf("Effective(%+v, %+v) = %+v, want %+v", tt.base, tt.p, got, tt.want)
			}
		})
	}
}

type fakeActivity map[string]bool

func (f fakeActivity) Active(route string) bool { return f[route] }

func TestMitigatorLimitFor(t *testing.T) {
	base := ratelimit.Limit{Rate: 100, Burst: 100}
	policy := Policy{Factor: 0.25, MinRate: 5, MinBurst: 5}
	tight := ratelimit.Limit{Rate: 25, Burst: 25}
	act := fakeActivity{"orders": true}
	m := NewMitigator(base, policy, act)

	if got := m.LimitFor("orders"); got != tight {
		t.Errorf("orders with an elevated verdict: limit = %+v, want %+v", got, tight)
	}
	if got := m.LimitFor("users"); got != base {
		t.Errorf("users without a verdict: limit = %+v, want the base %+v", got, base)
	}
	if got := m.LimitFor("unmatched"); got != base {
		t.Errorf("unmatched: limit = %+v, want the base %+v", got, base)
	}

	delete(act, "orders") // the verdict expired
	if got := m.LimitFor("orders"); got != base {
		t.Errorf("orders after the verdict expired: limit = %+v, want the base %+v", got, base)
	}
}

func TestMitigatorWithoutSourceNeverTightens(t *testing.T) {
	base := ratelimit.Limit{Rate: 100, Burst: 100}
	m := NewMitigator(base, Policy{0.25, 5, 5}, nil)
	if got := m.LimitFor("orders"); got != base {
		t.Errorf("limit = %+v, want the base %+v", got, base)
	}
}

func TestRegisterMetrics(t *testing.T) {
	active := map[string]bool{"orders": true}
	reg := prometheus.NewRegistry()
	RegisterMetrics(reg, []string{"orders", "users"}, func(route string) bool { return active[route] })

	want := `
# HELP mitigation_active 1 while the route's rate limit is tightened by an elevated verdict, else 0.
# TYPE mitigation_active gauge
mitigation_active{route="orders"} 1
mitigation_active{route="users"} 0
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(want), "mitigation_active"); err != nil {
		t.Error(err)
	}

	active["users"] = true // the gauge must read the state at scrape time
	active["orders"] = false
	want = `
# HELP mitigation_active 1 while the route's rate limit is tightened by an elevated verdict, else 0.
# TYPE mitigation_active gauge
mitigation_active{route="orders"} 0
mitigation_active{route="users"} 1
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(want), "mitigation_active"); err != nil {
		t.Error(err)
	}
}
