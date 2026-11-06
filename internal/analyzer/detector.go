package analyzer

// DetectorConfig tunes the baseline check. Out-of-range values are replaced by safe ones.
type DetectorConfig struct {
	Alpha         float64 // weight of the newest window in the baseline, 0 < Alpha <= 1
	WarmupWindows int     // windows used to learn the baseline before any flagging
	MinRequests   int     // windows with fewer requests are ignored completely
	MinErrorRate  float64 // never flag below this error rate
	Factor        float64 // flag when the error rate is at least Factor times the baseline
}

func (c DetectorConfig) withDefaults() DetectorConfig {
	if c.Alpha <= 0 || c.Alpha > 1 {
		c.Alpha = 0.2
	}
	if c.WarmupWindows < 1 {
		c.WarmupWindows = 1
	}
	if c.MinRequests < 1 {
		c.MinRequests = 1
	}
	if c.MinErrorRate < 0 {
		c.MinErrorRate = 0
	}
	if c.Factor < 1 {
		c.Factor = 1
	}
	return c
}

// Result is the outcome of checking one window.
type Result struct {
	Route     string
	Flagged   bool
	ErrorRate float64
	Baseline  float64 // the baseline the window was judged against
	Reason    string  // "too few requests", "warming up", "error rate above baseline", or "" for a normal window
}

type routeState struct {
	baseline float64
	seen     int // windows that have updated the baseline
}

func (s *routeState) update(rate, alpha float64) {
	if s.seen == 0 {
		s.baseline = rate
	} else {
		s.baseline = alpha*rate + (1-alpha)*s.baseline
	}
	s.seen++
}

// Detector keeps a rolling error-rate baseline per route. It is NOT safe for
// concurrent use: one goroutine (the analyzer loop) owns it.
type Detector struct {
	cfg    DetectorConfig
	routes map[string]*routeState
}

// NewDetector returns a detector with no history.
func NewDetector(cfg DetectorConfig) *Detector {
	return &Detector{cfg: cfg.withDefaults(), routes: make(map[string]*routeState)}
}

// Baseline returns the current baseline error rate for a route (0 if unknown).
func (d *Detector) Baseline(route string) float64 {
	if st := d.routes[route]; st != nil {
		return st.baseline
	}
	return 0
}

// Observe checks one finished window against the route's baseline.
func (d *Detector) Observe(ws WindowStats) Result {
	rate := ws.ErrorRate()
	st := d.routes[ws.Route]
	if st == nil {
		st = &routeState{}
		d.routes[ws.Route] = st
	}
	res := Result{Route: ws.Route, ErrorRate: rate, Baseline: st.baseline}

	// Too little data: say nothing and learn nothing.
	if ws.Total < d.cfg.MinRequests {
		res.Reason = "too few requests"
		return res
	}

	// Still learning what normal looks like.
	if st.seen < d.cfg.WarmupWindows {
		st.update(rate, d.cfg.Alpha)
		res.Baseline = st.baseline
		res.Reason = "warming up"
		return res
	}

	// A flagged window never moves the baseline, so an incident cannot become the new normal.
	if rate > 0 && rate >= d.cfg.MinErrorRate && rate >= d.cfg.Factor*st.baseline {
		res.Flagged = true
		res.Reason = "error rate above baseline"
		return res
	}

	st.update(rate, d.cfg.Alpha)
	res.Baseline = st.baseline
	return res
}
