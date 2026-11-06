package analyzer

import (
	"math"
	"sync"
	"testing"
)

func TestAggregatorCounts(t *testing.T) {
	a := NewAggregator()
	a.Add(Event{Route: "orders", Status: 200, LatencyMs: 2})
	a.Add(Event{Route: "orders", Status: 404, LatencyMs: 3})
	a.Add(Event{Route: "orders", Status: 502, LatencyMs: 100})
	a.Add(Event{Route: "orders", Status: 499, LatencyMs: 1}) // the client went away: not counted
	a.Add(Event{Route: "users", Status: 200, LatencyMs: 1})

	got := a.Rotate()
	if len(got) != 2 {
		t.Fatalf("Rotate() returned %d routes, want 2", len(got))
	}
	orders, users := got[0], got[1] // sorted by route name
	if orders.Route != "orders" || orders.Total != 3 || orders.Errors != 1 {
		t.Errorf("orders = {%s total %d errors %d}, want {orders total 3 errors 1}: a 404 is not an error and a 499 is ignored",
			orders.Route, orders.Total, orders.Errors)
	}
	if users.Route != "users" || users.Total != 1 || users.Errors != 0 {
		t.Errorf("users = {%s total %d errors %d}, want {users total 1 errors 0}", users.Route, users.Total, users.Errors)
	}
	if orders.Latency[0] != 2 || orders.Latency[4] != 1 {
		t.Errorf("orders latency buckets = %v, want 2 in bucket 0 (<=5ms) and 1 in bucket 4 (<=100ms)", orders.Latency)
	}
}

func TestRotateStartsFreshWindow(t *testing.T) {
	a := NewAggregator()
	a.Add(Event{Route: "orders", Status: 200})
	if got := a.Rotate(); len(got) != 1 {
		t.Fatalf("first Rotate() returned %d routes, want 1", len(got))
	}
	if got := a.Rotate(); len(got) != 0 {
		t.Fatalf("second Rotate() returned %d routes, want an empty window", len(got))
	}

	a.Add(Event{Route: "orders", Status: 500})
	got := a.Rotate()
	if len(got) != 1 || got[0].Total != 1 || got[0].Errors != 1 {
		t.Errorf("third Rotate() = %+v, want only the event added after the previous rotation", got)
	}
}

func TestBucketIndex(t *testing.T) {
	tests := []struct {
		ms   float64
		want int
	}{
		{0, 0},
		{5, 0}, // an edge belongs to the bucket it closes
		{5.0001, 1},
		{2500, 8},
		{2500.1, 9}, // overflow bucket
	}
	for _, tt := range tests {
		if got := bucketIndex(tt.ms); got != tt.want {
			t.Errorf("bucketIndex(%v) = %d, want %d", tt.ms, got, tt.want)
		}
	}
}

func TestQuantileMs(t *testing.T) {
	a := NewAggregator()
	for i := 0; i < 90; i++ {
		a.Add(Event{Route: "orders", Status: 200, LatencyMs: 2})
	}
	for i := 0; i < 9; i++ {
		a.Add(Event{Route: "orders", Status: 200, LatencyMs: 20})
	}
	a.Add(Event{Route: "orders", Status: 200, LatencyMs: 3000})
	ws := a.Rotate()[0]

	if got := ws.QuantileMs(0.5); got != 5 {
		t.Errorf("p50 = %v, want 5", got)
	}
	if got := ws.QuantileMs(0.95); got != 25 {
		t.Errorf("p95 = %v, want 25", got)
	}
	if got := ws.QuantileMs(1); !math.IsInf(got, 1) {
		t.Errorf("p100 = %v, want +Inf (the slowest request is in the overflow bucket)", got)
	}
	if got := (WindowStats{}).QuantileMs(0.5); got != 0 {
		t.Errorf("empty window p50 = %v, want 0", got)
	}
}

func TestConcurrentAdd(t *testing.T) {
	a := NewAggregator()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				a.Add(Event{Route: "orders", Status: 200, LatencyMs: 1})
			}
		}()
	}
	wg.Wait()

	got := a.Rotate()
	if len(got) != 1 || got[0].Total != 8000 {
		t.Errorf("Rotate() = %+v, want one route with total 8000", got)
	}
}
