package analyzer

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/verdict"
)

// Verdict and LevelElevated live in the verdict package so the gateway can read them
// without importing the analyzer. The alias keeps the analyzer's code unchanged.
type Verdict = verdict.Verdict

// LevelElevated is the only level written in v1: the route looks unhealthy.
const LevelElevated = verdict.LevelElevated

// VerdictStore keeps verdicts. *verdict.RedisStore implements it.
type VerdictStore interface {
	// Put stores v under its route and makes it disappear after ttl.
	// A later Put for the same route replaces the earlier one.
	Put(ctx context.Context, v Verdict, ttl time.Duration) error
}

// LogStore writes verdicts to the log.
type LogStore struct{ Logger *slog.Logger }

var _ VerdictStore = LogStore{}

// Put logs the verdict.
func (s LogStore) Put(ctx context.Context, v Verdict, ttl time.Duration) error {
	logger := s.Logger
	if logger == nil {
		logger = slog.Default()
	}
	attrs := []any{
		"route", v.Route, "level", v.Level, "reason", v.Reason,
		"error_rate", v.ErrorRate, "baseline", v.Baseline, "ttl", ttl,
	}
	if v.Explanation != nil {
		attrs = append(attrs,
			"severity", v.Explanation.Severity,
			"likely_cause", v.Explanation.LikelyCause,
			"suggested_action", v.Explanation.SuggestedAction)
	}
	logger.Log(ctx, slog.LevelWarn, "verdict", attrs...)
	return nil
}

// MultiStore writes every verdict to all its stores. A failing store does not stop the
// others; the errors are joined.
type MultiStore []VerdictStore

var _ VerdictStore = MultiStore{}

// Put writes v to every store.
func (m MultiStore) Put(ctx context.Context, v Verdict, ttl time.Duration) error {
	var errs []error
	for _, s := range m {
		if err := s.Put(ctx, v, ttl); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
