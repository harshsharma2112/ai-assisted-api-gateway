// Package analyzer turns request events into per-route windows and flags abnormal ones.
package analyzer

import (
	"math"
	"sort"
	"sync"
)

// Event is one request summary, decoded from the Kafka message the gateway publishes.
// The message has more fields (timestamp, method); windows do not need them.
type Event struct {
	Route     string  `json:"route"`
	Status    int     `json:"status"`
	LatencyMs float64 `json:"latency_ms"`
}

// latencyBoundsMs are the upper edges of the latency buckets, in milliseconds.
// There is one more bucket after the last edge for anything slower.
var latencyBoundsMs = []float64{5, 10, 25, 50, 100, 250, 500, 1000, 2500}

const statusClientClosedRequest = 499

// WindowStats summarises one route over one window.
type WindowStats struct {
	Route   string
	Total   int
	Errors  int
	Latency []int // len(latencyBoundsMs)+1 counts; the last one is the overflow bucket
}

// ErrorRate returns errors divided by total, or 0 for an empty window.
func (w WindowStats) ErrorRate() float64 {
	if w.Total == 0 {
		return 0
	}
	return float64(w.Errors) / float64(w.Total)
}

// QuantileMs returns an upper bound for the q-th latency quantile (0 < q <= 1):
// the upper edge of the bucket that contains it. It is +Inf when that bucket is the
// overflow bucket, and 0 for a window with no events.
func (w WindowStats) QuantileMs(q float64) float64 {
	n := 0
	for _, c := range w.Latency {
		n += c
	}
	if n == 0 {
		return 0
	}
	target := int(math.Ceil(q * float64(n)))
	if target < 1 {
		target = 1
	}
	cum := 0
	for i, c := range w.Latency {
		cum += c
		if cum >= target {
			if i < len(latencyBoundsMs) {
				return latencyBoundsMs[i]
			}
			return math.Inf(1)
		}
	}
	return math.Inf(1)
}

// Aggregator counts events per route for the current window. It is safe for
// concurrent use: the consumer calls Add while a timer calls Rotate.
type Aggregator struct {
	mu     sync.Mutex
	routes map[string]*WindowStats
}

// NewAggregator returns an empty aggregator.
func NewAggregator() *Aggregator {
	return &Aggregator{routes: make(map[string]*WindowStats)}
}

// Add counts one event. A 5xx is an error, a 4xx is not, and a 499 (the client
// went away) says nothing about the upstream and is ignored.
func (a *Aggregator) Add(e Event) {
	if e.Status == statusClientClosedRequest {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()

	ws := a.routes[e.Route]
	if ws == nil {
		ws = &WindowStats{Route: e.Route, Latency: make([]int, len(latencyBoundsMs)+1)}
		a.routes[e.Route] = ws
	}
	ws.Total++
	if e.Status >= 500 {
		ws.Errors++
	}
	ws.Latency[bucketIndex(e.LatencyMs)]++
}

// Rotate returns the stats of the window that just ended, sorted by route name,
// and starts a new empty window.
func (a *Aggregator) Rotate() []WindowStats {
	a.mu.Lock()
	old := a.routes
	a.routes = make(map[string]*WindowStats)
	a.mu.Unlock()

	out := make([]WindowStats, 0, len(old))
	for _, ws := range old {
		out = append(out, *ws)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Route < out[j].Route })
	return out
}

func bucketIndex(ms float64) int {
	for i, b := range latencyBoundsMs {
		if ms <= b {
			return i
		}
	}
	return len(latencyBoundsMs)
}
