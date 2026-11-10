// Package mitigation lets the gateway react to the analyzer's verdicts. The gateway only
// ever reads a local snapshot, so no request waits for Redis.
package mitigation

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/verdict"
)

// Fetcher reads the current verdicts for the given routes. *verdict.RedisStore implements it.
type Fetcher interface {
	Fetch(ctx context.Context, routes []string) (map[string]verdict.Verdict, error)
}

var _ Fetcher = (*verdict.RedisStore)(nil)

// Config configures a Refresher. Zero values mean the defaults noted below.
type Config struct {
	Fetcher      Fetcher          // required
	Routes       []string         // the routes to watch, from the gateway config
	MaxStaleness time.Duration    // verdicts are ignored when the snapshot is older; default 15s
	Timeout      time.Duration    // per fetch, default 1s
	Now          func() time.Time // default time.Now
	Logger       *slog.Logger     // default slog.Default()
}

type snapshot struct {
	verdicts  map[string]verdict.Verdict
	fetchedAt time.Time
}

// Refresher keeps a local snapshot of the analyzer's verdicts. It is safe for concurrent use.
type Refresher struct {
	cfg     Config
	snap    atomic.Pointer[snapshot]
	failing atomic.Bool // only used to log a failure once, not on every tick
}

// New returns a Refresher with no snapshot: nothing is active until the first successful Refresh.
func New(cfg Config) *Refresher {
	if cfg.MaxStaleness <= 0 {
		cfg.MaxStaleness = 15 * time.Second
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = time.Second
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	cfg.Routes = slices.Clone(cfg.Routes)
	return &Refresher{cfg: cfg}
}

// Refresh fetches the verdicts once and replaces the snapshot. When the fetch fails, the
// previous snapshot is kept: it stops counting once it is older than MaxStaleness.
func (r *Refresher) Refresh(ctx context.Context) error {
	fctx, cancel := context.WithTimeout(ctx, r.cfg.Timeout)
	defer cancel()

	got, err := r.cfg.Fetcher.Fetch(fctx, r.cfg.Routes)
	if err != nil {
		if ctx.Err() == nil && r.failing.CompareAndSwap(false, true) {
			r.cfg.Logger.Warn("verdict refresh is failing; the last snapshot is used until it goes stale",
				"error", err, "max_staleness", r.cfg.MaxStaleness)
		}
		return err
	}
	if r.failing.CompareAndSwap(true, false) {
		r.cfg.Logger.Info("verdict refresh recovered")
	}
	r.snap.Store(&snapshot{verdicts: maps.Clone(got), fetchedAt: r.cfg.Now()})
	return nil
}

// Run refreshes once at the start and then on every tick, until ctx is cancelled.
func (r *Refresher) Run(ctx context.Context, tick <-chan time.Time) {
	_ = r.Refresh(ctx) // a failure is logged by Refresh
	for {
		select {
		case <-tick:
			_ = r.Refresh(ctx)
		case <-ctx.Done():
			return
		}
	}
}

// Verdict returns the elevated verdict for route, if there is one and the snapshot is fresh.
func (r *Refresher) Verdict(route string) (verdict.Verdict, bool) {
	s := r.snap.Load()
	if s == nil {
		return verdict.Verdict{}, false
	}
	if r.cfg.Now().Sub(s.fetchedAt) > r.cfg.MaxStaleness {
		return verdict.Verdict{}, false
	}
	v, ok := s.verdicts[route]
	if !ok || v.Level != verdict.LevelElevated {
		return verdict.Verdict{}, false
	}
	return v, true
}

// Active reports whether route currently has an elevated verdict.
func (r *Refresher) Active(route string) bool {
	_, ok := r.Verdict(route)
	return ok
}
