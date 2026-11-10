package llm

import (
	"context"
	"errors"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/breaker"
	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/ratelimit"
)

// Guard puts a call budget and a circuit breaker in front of an Explainer.
type Guard struct {
	Inner   Explainer
	Limiter ratelimit.Limiter // the call budget; one shared key
	Limit   ratelimit.Limit
	Breaker *breaker.Breaker
}

var _ Explainer = (*Guard)(nil)

// Explain checks the budget first, so a call rejected by the breaker still uses a
// little budget. That is the safe direction: the budget is only ever spent too early.
func (g *Guard) Explain(ctx context.Context, in Input) (Explanation, error) {
	if ok, _ := g.Limiter.Allow("llm", g.Limit); !ok {
		return Explanation{}, ErrBudgetExceeded
	}
	done, ok := g.Breaker.Allow()
	if !ok {
		return Explanation{}, ErrCircuitOpen
	}

	exp, err := g.Inner.Explain(ctx, in)
	switch {
	case err == nil:
		done(breaker.Success)
	case errors.Is(err, ErrInvalidOutput):
		done(breaker.Success) // the service answered, so it is healthy
	case ctx.Err() != nil:
		done(breaker.Ignored) // our caller gave up: says nothing about the service
	default:
		done(breaker.Failure)
	}
	return exp, err
}
