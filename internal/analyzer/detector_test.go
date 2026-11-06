package analyzer

import (
	"math"
	"testing"
)

var dcfg = DetectorConfig{Alpha: 0.5, WarmupWindows: 3, MinRequests: 20, MinErrorRate: 0.05, Factor: 3}

func win(route string, total, errors int) WindowStats {
	return WindowStats{Route: route, Total: total, Errors: errors}
}

func near(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

// warm feeds the warm-up windows at a 2% error rate, so the baseline becomes 0.02.
func warm(d *Detector, route string) {
	for i := 0; i < dcfg.WarmupWindows; i++ {
		d.Observe(win(route, 100, 2))
	}
}

func TestWarmupNeverFlags(t *testing.T) {
	d := NewDetector(dcfg)
	for i := 0; i < dcfg.WarmupWindows; i++ {
		got := d.Observe(win("orders", 100, 90))
		if got.Flagged || got.Reason != "warming up" {
			t.Fatalf("window %d: flagged = %v reason = %q, want not flagged, %q", i+1, got.Flagged, got.Reason, "warming up")
		}
	}
}

func TestSpikeIsFlagged(t *testing.T) {
	d := NewDetector(dcfg)
	warm(d, "orders")

	got := d.Observe(win("orders", 100, 30))
	if !got.Flagged || got.Reason != "error rate above baseline" {
		t.Fatalf("flagged = %v reason = %q, want flagged for a 30%% error rate", got.Flagged, got.Reason)
	}
	if !near(got.ErrorRate, 0.3) || !near(got.Baseline, 0.02) {
		t.Errorf("rate = %v baseline = %v, want 0.3 and 0.02", got.ErrorRate, got.Baseline)
	}
}

func TestNormalNoiseIsNotFlagged(t *testing.T) {
	d := NewDetector(dcfg)
	warm(d, "orders")

	for _, errs := range []int{1, 4, 3, 5} {
		if got := d.Observe(win("orders", 100, errs)); got.Flagged {
			t.Errorf("%d%% error rate flagged against baseline %v, want not flagged", errs, got.Baseline)
		}
	}
}

func TestAbsoluteFloorIsRespected(t *testing.T) {
	d := NewDetector(dcfg)
	for i := 0; i < dcfg.WarmupWindows; i++ {
		d.Observe(win("orders", 100, 0)) // baseline 0
	}

	if got := d.Observe(win("orders", 100, 2)); got.Flagged {
		t.Error("2% flagged, want not flagged: below the 5% floor even though the baseline is 0")
	}
	if got := d.Observe(win("orders", 100, 5)); !got.Flagged {
		t.Error("5% not flagged, want flagged: it reaches the floor and the baseline is 0")
	}
}

func TestTooFewRequestsAreIgnored(t *testing.T) {
	d := NewDetector(dcfg)
	warm(d, "orders")

	got := d.Observe(win("orders", 10, 10))
	if got.Flagged || got.Reason != "too few requests" {
		t.Errorf("flagged = %v reason = %q, want not flagged, %q", got.Flagged, got.Reason, "too few requests")
	}
	if !near(d.Baseline("orders"), 0.02) {
		t.Errorf("baseline = %v, want 0.02 unchanged: a tiny window must not teach the baseline", d.Baseline("orders"))
	}
}

func TestTooFewRequestsDoNotCountTowardWarmup(t *testing.T) {
	d := NewDetector(dcfg)
	for i := 0; i < 5; i++ {
		d.Observe(win("orders", 5, 5))
	}
	got := d.Observe(win("orders", 100, 90))
	if got.Flagged || got.Reason != "warming up" {
		t.Errorf("flagged = %v reason = %q, want still warming up after only tiny windows", got.Flagged, got.Reason)
	}
}

func TestFlaggedWindowDoesNotMoveBaseline(t *testing.T) {
	d := NewDetector(dcfg)
	warm(d, "orders")

	for i := 0; i < 3; i++ {
		if got := d.Observe(win("orders", 100, 30)); !got.Flagged {
			t.Fatalf("window %d of a persistent incident not flagged: the baseline drifted toward it", i+1)
		}
	}
	if !near(d.Baseline("orders"), 0.02) {
		t.Errorf("baseline = %v, want 0.02: flagged windows must not update it", d.Baseline("orders"))
	}
}

func TestRecoversAfterIncident(t *testing.T) {
	d := NewDetector(dcfg)
	warm(d, "orders")
	d.Observe(win("orders", 100, 30))

	got := d.Observe(win("orders", 100, 2))
	if got.Flagged {
		t.Error("a normal window after the incident is flagged, want not flagged")
	}
}

func TestRoutesAreIndependent(t *testing.T) {
	d := NewDetector(dcfg)
	warm(d, "orders")

	if got := d.Observe(win("users", 100, 90)); got.Flagged || got.Reason != "warming up" {
		t.Errorf("users: flagged = %v reason = %q, want its own warm-up", got.Flagged, got.Reason)
	}
	if got := d.Observe(win("orders", 100, 30)); !got.Flagged {
		t.Error("orders not flagged, want flagged: users must not affect it")
	}
}
