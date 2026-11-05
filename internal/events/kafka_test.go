package events

import (
	"encoding/json"
	"testing"
	"time"
)

func TestToMessage(t *testing.T) {
	e := Event{
		Timestamp: time.Date(2026, 11, 2, 10, 0, 0, 0, time.UTC),
		Route:     "orders",
		Method:    "GET",
		Status:    502,
		Latency:   1500 * time.Microsecond,
	}
	m, err := toMessage(e)
	if err != nil {
		t.Fatalf("toMessage() error: %v", err)
	}
	if string(m.Key) != "orders" {
		t.Errorf("key = %q, want %q", m.Key, "orders")
	}

	var got map[string]any
	if err := json.Unmarshal(m.Value, &got); err != nil {
		t.Fatalf("value is not valid JSON: %v", err)
	}
	want := map[string]any{
		"timestamp":  "2026-11-02T10:00:00Z",
		"route":      "orders",
		"method":     "GET",
		"status":     float64(502),
		"latency_ms": 1.5,
	}
	for k, w := range want {
		if got[k] != w {
			t.Errorf("%s = %v, want %v", k, got[k], w)
		}
	}
	if len(got) != len(want) {
		t.Errorf("value has %d fields, want %d (no extra fields such as client IP)", len(got), len(want))
	}
}

func TestToMessageKeyIsRoute(t *testing.T) {
	for _, route := range []string{"orders", "users", "unmatched"} {
		m, err := toMessage(Event{Route: route})
		if err != nil {
			t.Fatal(err)
		}
		if string(m.Key) != route {
			t.Errorf("key = %q, want %q", m.Key, route)
		}
	}
}
