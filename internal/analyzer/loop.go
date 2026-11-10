package analyzer

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"
)

// Msg is one message read from the event topic.
type Msg struct {
	Topic     string
	Partition int
	Offset    int64
	Value     []byte
}

// Source is where events come from. *KafkaSource implements it.
type Source interface {
	Fetch(ctx context.Context) (Msg, error)
	Commit(ctx context.Context, msgs ...Msg) error
}

// WindowResult is one route's stats for a finished window and the detector's verdict on it.
type WindowResult struct {
	Stats  WindowStats
	Result Result
}

// Handler receives the results of every finished window that had events.
// It runs on the loop goroutine, so it must be bounded by timeouts: while it
// runs, no new window is closed. Messages simply wait in Kafka meanwhile.
type Handler func(ctx context.Context, results []WindowResult)

// Loop reads events, closes a window on every Tick and feeds the detector.
type Loop struct {
	Source   Source
	Tick     <-chan time.Time // one value per window
	Detector *Detector
	Handle   Handler
	Logger   *slog.Logger // nil means slog.Default()
}

// Run blocks until ctx is cancelled (it then returns nil) or the source fails
// (it then returns the error). It owns the aggregator, the detector and the
// pending offsets, so none of them needs a lock.
func (l *Loop) Run(ctx context.Context) error {
	logger := l.Logger
	if logger == nil {
		logger = slog.Default()
	}

	rctx, cancel := context.WithCancel(ctx)
	msgs := make(chan Msg)
	errc := make(chan error, 1) // the reader sends at most once, then exits
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			m, err := l.Source.Fetch(rctx)
			if err != nil {
				errc <- err
				return
			}
			select {
			case msgs <- m:
			case <-rctx.Done():
				return
			}
		}
	}()
	// Stop the reader and wait for it, so Run never leaves a goroutine behind.
	defer func() {
		cancel()
		<-readerDone
	}()

	agg := NewAggregator()
	pending := make(map[int]Msg) // newest message per partition since the last successful commit

	for {
		select {
		case m := <-msgs:
			var e Event
			if err := json.Unmarshal(m.Value, &e); err != nil {
				logger.Warn("skipping malformed event", "partition", m.Partition, "offset", m.Offset, "error", err)
			} else {
				agg.Add(e)
			}
			pending[m.Partition] = m // malformed messages are committed too
		case <-l.Tick:
			l.closeWindow(ctx, logger, agg, pending)
		case err := <-errc:
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("fetch: %w", err)
		case <-ctx.Done():
			return nil
		}
	}
}

// closeWindow judges the finished window, hands the results to the handler, and only
// then commits offsets. If the commit fails, pending is kept and the next window retries.
func (l *Loop) closeWindow(ctx context.Context, logger *slog.Logger, agg *Aggregator, pending map[int]Msg) {
	stats := agg.Rotate()
	results := make([]WindowResult, 0, len(stats))
	for _, ws := range stats {
		results = append(results, WindowResult{Stats: ws, Result: l.Detector.Observe(ws)})
	}
	if len(results) > 0 && l.Handle != nil {
		l.Handle(ctx, results)
	}

	if len(pending) == 0 {
		return
	}
	msgs := make([]Msg, 0, len(pending))
	for _, m := range pending {
		msgs = append(msgs, m)
	}
	if err := l.Source.Commit(ctx, msgs...); err != nil {
		logger.Warn("commit offsets failed, will retry at the next window", "error", err)
		return
	}
	clear(pending)
}
