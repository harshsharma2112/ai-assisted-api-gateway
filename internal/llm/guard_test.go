package llm

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/breaker"
	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/ratelimit"
)

type fakeClock struct{ t time.Time }

func (c *fakeClock) Now() time.Time          { return c.t }
func (c *fakeClock) Advance(d time.Duration) { c.t = c.t.Add(d) }

type fakeExplainer struct {
	calls int
	errs  []error // the error for each call in order; the last one repeats
}

func (f *fakeExplainer) Explain(ctx context.Context, in Input) (Explanation, error) {
	i := f.calls
	f.calls++
	var err error
	switch {
	case i < len(f.errs):
		err = f.errs[i]
	case len(f.errs) > 0:
		err = f.errs[len(f.errs)-1]
	}
	if err != nil {
		return Explanation{}, err
	}
	return Explanation{Severity: "low", LikelyCause: "x", SuggestedAction: "y"}, nil
}

func newGuard(inner Explainer, rate float64, burst, threshold int) (*Guard, *fakeClock) {
	clk := &fakeClock{t: time.Unix(1_000_000, 0)}
	return &Guard{
		Inner:   inner,
		Limiter: ratelimit.NewTokenBucket(clk),
		Limit:   ratelimit.Limit{Rate: rate, Burst: burst},
		Breaker: breaker.New(breaker.Config{FailureThreshold: threshold, OpenDuration: time.Minute, MaxProbes: 1}, clk),
	}, clk
}

func TestGuardPassesThroughSuccess(t *testing.T) {
	f := &fakeExplainer{}
	g, _ := newGuard(f, 1000, 1000, 3)

	exp, err := g.Explain(context.Background(), testInput)
	if err != nil || exp.Severity != "low" || f.calls != 1 {
		t.Errorf("Explain() = %+v, %v with %d inner calls, want the inner result and 1 call", exp, err, f.calls)
	}
}

func TestGuardBudget(t *testing.T) {
	f := &fakeExplainer{}
	g, clk := newGuard(f, 1.0/60, 2, 3) // one call a minute, bursts of 2

	for i := 0; i < 2; i++ {
		if _, err := g.Explain(context.Background(), testInput); err != nil {
			t.Fatalf("call %d: error = %v, want allowed (burst of 2)", i+1, err)
		}
	}
	if _, err := g.Explain(context.Background(), testInput); !errors.Is(err, ErrBudgetExceeded) {
		t.Errorf("third call: error = %v, want ErrBudgetExceeded", err)
	}
	if f.calls != 2 {
		t.Errorf("inner calls = %d, want 2: an over-budget call must not reach the model", f.calls)
	}

	clk.Advance(time.Minute)
	if _, err := g.Explain(context.Background(), testInput); err != nil {
		t.Errorf("call after a minute: error = %v, want allowed again", err)
	}
}

func TestGuardBreakerOpensAfterFailures(t *testing.T) {
	boom := errors.New("boom")
	f := &fakeExplainer{errs: []error{boom}}
	g, _ := newGuard(f, 1000, 1000, 2)

	for i := 0; i < 2; i++ {
		if _, err := g.Explain(context.Background(), testInput); !errors.Is(err, boom) {
			t.Fatalf("call %d: error = %v, want boom", i+1, err)
		}
	}
	if _, err := g.Explain(context.Background(), testInput); !errors.Is(err, ErrCircuitOpen) {
		t.Errorf("third call: error = %v, want ErrCircuitOpen", err)
	}
	if f.calls != 2 {
		t.Errorf("inner calls = %d, want 2: an open breaker must not call the model", f.calls)
	}
}

func TestGuardInvalidOutputDoesNotOpenBreaker(t *testing.T) {
	f := &fakeExplainer{errs: []error{ErrInvalidOutput}}
	g, _ := newGuard(f, 1000, 1000, 2)

	for i := 0; i < 5; i++ {
		_, err := g.Explain(context.Background(), testInput)
		if !errors.Is(err, ErrInvalidOutput) {
			t.Fatalf("call %d: error = %v, want ErrInvalidOutput (the service is healthy)", i+1, err)
		}
	}
	if f.calls != 5 {
		t.Errorf("inner calls = %d, want 5", f.calls)
	}
}

func TestGuardCancellationDoesNotOpenBreaker(t *testing.T) {
	f := &fakeExplainer{errs: []error{context.Canceled}}
	g, _ := newGuard(f, 1000, 1000, 2)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	for i := 0; i < 5; i++ {
		_, err := g.Explain(ctx, testInput)
		if errors.Is(err, ErrCircuitOpen) {
			t.Fatalf("call %d: the breaker opened because our own caller cancelled", i+1)
		}
	}
	if f.calls != 5 {
		t.Errorf("inner calls = %d, want 5", f.calls)
	}
}
