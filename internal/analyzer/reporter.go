package analyzer

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/llm"
)

// ReporterConfig configures a Reporter. Zero values mean the defaults noted below.
type ReporterConfig struct {
	Store          VerdictStore  // required
	Explainer      llm.Explainer // nil means: no explanations, no workers
	TTL            time.Duration // verdict lifetime, default 1m
	WindowSeconds  float64       // window length, sent to the model as context
	Workers        int           // explanation workers, default 2
	QueueSize      int           // pending explanations, default 16; more are skipped
	ExplainTimeout time.Duration // per explanation, default 30s
	StoreTimeout   time.Duration // per store write, default 5s
	Logger         *slog.Logger
	Now            func() time.Time // default time.Now
}

type job struct {
	seq     uint64
	verdict Verdict
	input   llm.Input
}

// Reporter turns flagged windows into verdicts. Handle never waits for the model.
type Reporter struct {
	cfg ReporterConfig

	jobs      chan job
	done      chan struct{}
	base      context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce sync.Once

	mu   sync.Mutex
	next uint64
	seq  map[string]uint64 // newest verdict number per route
}

// NewReporter starts the explanation workers (if there is an Explainer).
func NewReporter(cfg ReporterConfig) *Reporter {
	if cfg.TTL <= 0 {
		cfg.TTL = time.Minute
	}
	if cfg.Workers < 1 {
		cfg.Workers = 2
	}
	if cfg.QueueSize < 1 {
		cfg.QueueSize = 16
	}
	if cfg.ExplainTimeout <= 0 {
		cfg.ExplainTimeout = 30 * time.Second
	}
	if cfg.StoreTimeout <= 0 {
		cfg.StoreTimeout = 5 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}

	base, cancel := context.WithCancel(context.Background())
	r := &Reporter{
		cfg:    cfg,
		jobs:   make(chan job, cfg.QueueSize),
		done:   make(chan struct{}),
		base:   base,
		cancel: cancel,
		seq:    make(map[string]uint64),
	}
	if cfg.Explainer != nil {
		r.wg.Add(cfg.Workers)
		for i := 0; i < cfg.Workers; i++ {
			go r.worker()
		}
	}
	return r
}

// Handle matches the Handler type. It runs on the analyzer loop, so it only waits for
// the store (bounded by StoreTimeout) and never for the model.
func (r *Reporter) Handle(ctx context.Context, results []WindowResult) {
	for _, res := range results {
		if res.Result.Flagged {
			r.report(ctx, res)
		}
	}
}

func (r *Reporter) report(ctx context.Context, res WindowResult) {
	logger := r.cfg.Logger
	now := r.cfg.Now()
	v := Verdict{
		Route:     res.Stats.Route,
		Level:     LevelElevated,
		Reason:    res.Result.Reason,
		ErrorRate: res.Result.ErrorRate,
		Baseline:  res.Result.Baseline,
		Created:   now,
		ExpiresAt: now.Add(r.cfg.TTL),
	}

	r.mu.Lock()
	r.next++
	seq := r.next
	r.seq[v.Route] = seq
	r.mu.Unlock()

	if err := r.put(ctx, v, r.cfg.TTL); err != nil {
		// No retry: the next window refreshes the verdict. No explanation either, since
		// that write would most likely fail too and would spend model budget for nothing.
		logger.Warn("could not store the verdict", "route", v.Route, "error", err)
		return
	}
	if r.cfg.Explainer == nil {
		return
	}

	j := job{seq: seq, verdict: v, input: llm.Input{
		Route:         v.Route,
		WindowSeconds: r.cfg.WindowSeconds,
		Total:         res.Stats.Total,
		Errors:        res.Stats.Errors,
		ErrorRate:     res.Result.ErrorRate,
		Baseline:      res.Result.Baseline,
		P50Ms:         res.Stats.QuantileMs(0.5),
		P95Ms:         res.Stats.QuantileMs(0.95),
		Reason:        res.Result.Reason,
	}}
	select {
	case <-r.done:
	case r.jobs <- j:
	default:
		logger.Warn("explanation queue is full, skipping the explanation", "route", v.Route)
	}
}

func (r *Reporter) worker() {
	defer r.wg.Done()
	for {
		select {
		case j := <-r.jobs:
			r.explain(j)
		case <-r.done:
			return
		}
	}
}

func (r *Reporter) explain(j job) {
	logger := r.cfg.Logger
	ctx, cancel := context.WithTimeout(r.base, r.cfg.ExplainTimeout)
	defer cancel()

	exp, err := r.cfg.Explainer.Explain(ctx, j.input)
	if err != nil {
		if errors.Is(err, llm.ErrBudgetExceeded) || errors.Is(err, llm.ErrCircuitOpen) {
			logger.Info("no explanation", "route", j.verdict.Route, "reason", err)
		} else {
			logger.Warn("explanation failed", "route", j.verdict.Route, "error", err)
		}
		return
	}

	r.mu.Lock()
	current := r.seq[j.verdict.Route] == j.seq
	r.mu.Unlock()
	if !current {
		logger.Info("dropping a stale explanation: a newer verdict exists", "route", j.verdict.Route)
		return
	}
	remaining := j.verdict.ExpiresAt.Sub(r.cfg.Now())
	if remaining <= 0 {
		return // the verdict has expired; an explanation must not bring it back
	}

	v := j.verdict
	v.Explanation = &exp
	if err := r.put(r.base, v, remaining); err != nil {
		logger.Warn("could not store the explanation", "route", v.Route, "error", err)
	}
}

func (r *Reporter) put(ctx context.Context, v Verdict, ttl time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.StoreTimeout)
	defer cancel()
	return r.cfg.Store.Put(ctx, v, ttl)
}

// Close stops the workers and cancels explanations that are still running. It waits
// for them until ctx expires. It is safe to call more than once.
func (r *Reporter) Close(ctx context.Context) error {
	r.closeOnce.Do(func() {
		close(r.done)
		r.cancel()
	})
	finished := make(chan struct{})
	go func() {
		r.wg.Wait()
		close(finished)
	}()
	select {
	case <-finished:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
