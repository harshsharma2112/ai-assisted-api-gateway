package verdict

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/llm"
)

var created = time.Date(2026, 11, 6, 10, 0, 0, 0, time.UTC)

func sample(route string, rate float64) Verdict {
	return Verdict{
		Route: route, Level: LevelElevated, Reason: "error rate above baseline",
		ErrorRate: rate, Baseline: 0.02, Created: created, ExpiresAt: created.Add(time.Minute),
	}
}

func newStore(t *testing.T) (*RedisStore, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	s := NewRedisStore(mr.Addr())
	t.Cleanup(func() { s.Close() })
	return s, mr
}

func ctx(t *testing.T) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	t.Cleanup(cancel)
	return c
}

func TestPutStoresJSONWithTTL(t *testing.T) {
	s, mr := newStore(t)
	if err := s.Put(ctx(t), sample("orders", 0.4), 90*time.Second); err != nil {
		t.Fatalf("Put() error: %v", err)
	}

	raw, err := mr.Get("verdict:orders")
	if err != nil {
		t.Fatalf("key verdict:orders not found: %v", err)
	}
	var got Verdict
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		t.Fatalf("stored value is not JSON: %v", err)
	}
	if got.Route != "orders" || got.Level != LevelElevated || got.ErrorRate != 0.4 {
		t.Errorf("stored verdict = %+v, want route orders, level elevated, error rate 0.4", got)
	}
	if ttl := mr.TTL("verdict:orders"); ttl != 90*time.Second {
		t.Errorf("ttl = %v, want 90s", ttl)
	}
}

func TestPutRefusesNonPositiveTTL(t *testing.T) {
	s, mr := newStore(t)
	for _, ttl := range []time.Duration{0, -time.Second} {
		if err := s.Put(ctx(t), sample("orders", 0.4), ttl); err == nil {
			t.Errorf("Put() with ttl %v: error = nil, want a refusal", ttl)
		}
	}
	if mr.Exists("verdict:orders") {
		t.Error("a verdict was stored without a valid expiry")
	}
}

func TestPutRefusesBadRouteNames(t *testing.T) {
	s, mr := newStore(t)
	for _, route := range []string{"", "bad route", "a:b", `x"y`, strings.Repeat("a", 65)} {
		if err := s.Put(ctx(t), sample(route, 0.4), time.Minute); err == nil {
			t.Errorf("Put() with route %q: error = nil, want a refusal", route)
		}
	}
	if keys := mr.Keys(); len(keys) != 0 {
		t.Errorf("keys = %v, want none: bad route names must never become keys", keys)
	}
}

func TestFetchReturnsOnlyExistingVerdicts(t *testing.T) {
	s, _ := newStore(t)
	if err := s.Put(ctx(t), sample("orders", 0.4), time.Minute); err != nil {
		t.Fatal(err)
	}

	got, err := s.Fetch(ctx(t), []string{"orders", "users"})
	if err != nil {
		t.Fatalf("Fetch() error: %v", err)
	}
	if len(got) != 1 || got["orders"].ErrorRate != 0.4 {
		t.Errorf("Fetch() = %+v, want only orders", got)
	}
}

func TestFetchEmptyRouteList(t *testing.T) {
	s, _ := newStore(t)
	got, err := s.Fetch(ctx(t), nil)
	if err != nil || len(got) != 0 {
		t.Errorf("Fetch(nil) = %+v, %v, want an empty map and no error", got, err)
	}
}

func TestFetchIgnoresMalformedAndMismatchedValues(t *testing.T) {
	s, mr := newStore(t)
	if err := mr.Set("verdict:orders", "not json"); err != nil {
		t.Fatal(err)
	}
	other, _ := json.Marshal(sample("users", 0.9))
	if err := mr.Set("verdict:payments", string(other)); err != nil { // a value for a different route
		t.Fatal(err)
	}

	got, err := s.Fetch(ctx(t), []string{"orders", "payments"})
	if err != nil {
		t.Fatalf("Fetch() error: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("Fetch() = %+v, want no verdicts: bad data must mean no action", got)
	}
}

func TestVerdictExpires(t *testing.T) {
	s, mr := newStore(t)
	if err := s.Put(ctx(t), sample("orders", 0.4), 10*time.Second); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Fetch(ctx(t), []string{"orders"}); len(got) != 1 {
		t.Fatalf("before expiry: Fetch() = %+v, want 1 verdict", got)
	}

	mr.FastForward(11 * time.Second)
	got, err := s.Fetch(ctx(t), []string{"orders"})
	if err != nil || len(got) != 0 {
		t.Errorf("after expiry: Fetch() = %+v, %v, want no verdicts", got, err)
	}
}

func TestPutReplacesEarlierVerdict(t *testing.T) {
	s, _ := newStore(t)
	if err := s.Put(ctx(t), sample("orders", 0.4), time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx(t), sample("orders", 0.7), time.Minute); err != nil {
		t.Fatal(err)
	}
	got, _ := s.Fetch(ctx(t), []string{"orders"})
	if got["orders"].ErrorRate != 0.7 {
		t.Errorf("error rate = %v, want 0.7 from the newer verdict", got["orders"].ErrorRate)
	}
}

func TestExplanationRoundTrips(t *testing.T) {
	s, _ := newStore(t)
	v := sample("orders", 0.4)
	v.Explanation = &llm.Explanation{Severity: "high", LikelyCause: "bad deploy", SuggestedAction: "roll back"}
	if err := s.Put(ctx(t), v, time.Minute); err != nil {
		t.Fatal(err)
	}
	got, _ := s.Fetch(ctx(t), []string{"orders"})
	e := got["orders"].Explanation
	if e == nil || e.Severity != "high" || e.LikelyCause != "bad deploy" {
		t.Errorf("explanation = %+v, want it to survive the round trip", e)
	}
}

func TestRedisDownReturnsErrors(t *testing.T) {
	s := NewRedisStore("127.0.0.1:1") // nothing listens here
	defer s.Close()

	if err := s.Put(ctx(t), sample("orders", 0.4), time.Minute); err == nil {
		t.Error("Put() error = nil, want an error when Redis is unreachable")
	}
	if _, err := s.Fetch(ctx(t), []string{"orders"}); err == nil {
		t.Error("Fetch() error = nil, want an error when Redis is unreachable")
	}
}
