package events

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// fakeSink records what it receives. It can be made to block, or to fail.
type fakeSink struct {
	mu      sync.Mutex
	got     []Event
	block   chan struct{} // when non-nil, Write waits for it to be closed or for ctx to end
	entered chan struct{} // gets a signal when a Write starts (needs a buffer of 1)
	err     error
}

func (s *fakeSink) Write(ctx context.Context, batch []Event) error {
	if s.entered != nil {
		select {
		case s.entered <- struct{}{}:
		default:
		}
	}
	if s.block != nil {
		select {
		case <-s.block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.mu.Lock()
	s.got = append(s.got, batch...) // copy: the publisher reuses the batch slice
	s.mu.Unlock()
	return s.err
}

func (s *fakeSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.got)
}

func closeWithin(t *testing.T, p *BufferedPublisher, d time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	if err := p.Close(ctx); err != nil {
		t.Fatalf("Close() error: %v", err)
	}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", what)
}

func waitEntered(t *testing.T, s *fakeSink) {
	t.Helper()
	select {
	case <-s.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("the sink was never written to")
	}
}

func waitGoroutines(t *testing.T, before int) {
	t.Helper()
	eventually(t, "goroutines to return to the starting count", func() bool {
		return runtime.NumGoroutine() <= before
	})
}

func TestCloseFlushesBufferedEvents(t *testing.T) {
	sink := &fakeSink{}
	// A huge batch and a slow timer: only Close can flush these events.
	p := NewPublisher(sink, Options{BatchSize: 1000, FlushInterval: time.Hour, SampleRate: 1})
	for i := 0; i < 50; i++ {
		p.Publish(Event{Route: "orders"})
	}
	closeWithin(t, p, 2*time.Second)

	if got := sink.count(); got != 50 {
		t.Errorf("sink received %d events, want 50", got)
	}
	if got := p.Dropped(); got != 0 {
		t.Errorf("dropped = %d, want 0", got)
	}
}

func TestFlushOnInterval(t *testing.T) {
	sink := &fakeSink{}
	p := NewPublisher(sink, Options{BatchSize: 100, FlushInterval: 20 * time.Millisecond, SampleRate: 1})
	for i := 0; i < 3; i++ {
		p.Publish(Event{})
	}
	eventually(t, "the timer to flush a partial batch", func() bool { return sink.count() == 3 })
	closeWithin(t, p, 2*time.Second)
}

func TestPublishNeverBlocksWhenSinkStuck(t *testing.T) {
	sink := &fakeSink{block: make(chan struct{}), entered: make(chan struct{}, 1)}
	p := NewPublisher(sink, Options{BufferSize: 5, BatchSize: 1, FlushInterval: time.Hour, WriteTimeout: time.Hour, SampleRate: 1})

	p.Publish(Event{Route: "first"})
	waitEntered(t, sink) // the worker is now stuck inside Write
	for i := 0; i < 5; i++ {
		p.Publish(Event{}) // fills the buffer
	}

	finished := make(chan struct{})
	go func() {
		for i := 0; i < 100; i++ {
			p.Publish(Event{})
		}
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("Publish blocked while the sink was stuck")
	}
	if got := p.Dropped(); got != 100 {
		t.Errorf("dropped = %d, want 100", got)
	}

	close(sink.block) // unstick the sink so the worker can finish
	closeWithin(t, p, 2*time.Second)
}

func TestCloseReturnsOnDeadlineWhenSinkStuck(t *testing.T) {
	before := runtime.NumGoroutine()
	sink := &fakeSink{block: make(chan struct{}), entered: make(chan struct{}, 1)}
	p := NewPublisher(sink, Options{BufferSize: 10, BatchSize: 1, FlushInterval: time.Hour, WriteTimeout: 300 * time.Millisecond, SampleRate: 1})

	p.Publish(Event{})
	waitEntered(t, sink)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := p.Close(ctx)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Close() error = %v, want %v", err, context.DeadlineExceeded)
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("Close took %v, want it to give up near its 50ms deadline", took)
	}
	// The worker stays stuck until its write times out (300ms), then exits.
	waitGoroutines(t, before)
}

func TestCloseLeavesNoGoroutines(t *testing.T) {
	before := runtime.NumGoroutine()
	p := NewPublisher(&fakeSink{}, Options{Workers: 3, SampleRate: 1})
	for i := 0; i < 10; i++ {
		p.Publish(Event{})
	}
	closeWithin(t, p, 2*time.Second)

	waitGoroutines(t, before)
}

func TestSamplingRates(t *testing.T) {
	tests := []struct {
		name string
		rate float64
		want int
	}{
		{"rate 0 publishes nothing", 0, 0},
		{"rate 1 publishes everything", 1, 100},
		{"rate above 1 is treated as 1", 5, 100},
		{"negative rate is treated as 0", -1, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sink := &fakeSink{}
			p := NewPublisher(sink, Options{BufferSize: 1000, SampleRate: tt.rate, FlushInterval: time.Hour})
			for i := 0; i < 100; i++ {
				p.Publish(Event{})
			}
			closeWithin(t, p, 2*time.Second)

			if got := sink.count(); got != tt.want {
				t.Errorf("sink received %d events, want %d", got, tt.want)
			}
			if got := p.Dropped(); got != 0 {
				t.Errorf("dropped = %d, want 0 (sampled-out events are not drops)", got)
			}
		})
	}
}

func TestSamplingWithFakeRand(t *testing.T) {
	sink := &fakeSink{}
	p := NewPublisher(sink, Options{SampleRate: 0.5, FlushInterval: time.Hour})
	seq := []float64{0.1, 0.9, 0.49, 0.5}
	i := 0
	p.rand = func() float64 {
		v := seq[i]
		i++
		return v
	}
	for range seq {
		p.Publish(Event{})
	}
	closeWithin(t, p, 2*time.Second)

	if got := sink.count(); got != 2 {
		t.Errorf("sink received %d events, want 2 (a draw below the rate is kept)", got)
	}
}

func TestPublishAfterCloseIsDropped(t *testing.T) {
	p := NewPublisher(&fakeSink{}, Options{SampleRate: 1})
	closeWithin(t, p, 2*time.Second)

	p.Publish(Event{}) // must not panic
	if got := p.Dropped(); got != 1 {
		t.Errorf("dropped = %d, want 1", got)
	}
	closeWithin(t, p, 2*time.Second) // a second Close is harmless
}

func TestWriteErrorCountsFailed(t *testing.T) {
	sink := &fakeSink{err: errors.New("broker down")}
	p := NewPublisher(sink, Options{BatchSize: 100, FlushInterval: time.Hour, SampleRate: 1})
	for i := 0; i < 5; i++ {
		p.Publish(Event{})
	}
	closeWithin(t, p, 2*time.Second)

	if got := p.Failed(); got != 5 {
		t.Errorf("failed = %d, want 5", got)
	}
}

func TestConcurrentPublish(t *testing.T) {
	sink := &fakeSink{}
	p := NewPublisher(sink, Options{BufferSize: 100000, BatchSize: 500, FlushInterval: 10 * time.Millisecond, Workers: 2, SampleRate: 1})

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				p.Publish(Event{Route: "orders"})
			}
		}()
	}
	wg.Wait()
	closeWithin(t, p, 5*time.Second)

	if got := int64(sink.count()) + p.Dropped(); got != 8000 {
		t.Errorf("received + dropped = %d, want 8000 (nothing may disappear silently)", got)
	}
}

func TestMetrics(t *testing.T) {
	sink := &fakeSink{block: make(chan struct{}), entered: make(chan struct{}, 1)}
	p := NewPublisher(sink, Options{BufferSize: 1, BatchSize: 1, FlushInterval: time.Hour, WriteTimeout: time.Hour, SampleRate: 1})
	reg := prometheus.NewRegistry()
	p.RegisterMetrics(reg)

	p.Publish(Event{})
	waitEntered(t, sink)
	p.Publish(Event{}) // fills the one-slot buffer
	for i := 0; i < 3; i++ {
		p.Publish(Event{}) // dropped
	}

	want := `
# HELP events_dropped_total Events dropped because the buffer was full or the publisher was closed.
# TYPE events_dropped_total counter
events_dropped_total 3
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(want), "events_dropped_total"); err != nil {
		t.Error(err)
	}

	close(sink.block)
	closeWithin(t, p, 2*time.Second)
}
