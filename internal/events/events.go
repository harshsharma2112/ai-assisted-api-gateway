// Package events publishes request summaries to a message broker without ever
// slowing down the request path.
package events

import (
	"context"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Event is a small summary of one request. It carries no bodies and no client IPs.
type Event struct {
	Timestamp time.Time
	Route     string
	Method    string
	Status    int
	Latency   time.Duration
}

// Publisher accepts events without ever blocking the caller.
type Publisher interface {
	// Publish hands an event over. It never blocks; the event may be sampled out or dropped.
	Publish(Event)
	// Close flushes buffered events until ctx expires, then stops.
	Close(ctx context.Context) error
}

// Sink receives batches of events. In production it writes to Kafka.
// Write must respect ctx and must not keep batch after it returns, because
// the publisher reuses the slice.
type Sink interface {
	Write(ctx context.Context, batch []Event) error
}

// Options tunes a BufferedPublisher. Zero values mean defaults, except SampleRate:
// 0 means "publish nothing" and 1 means "publish everything". The config layer
// is responsible for choosing a default of 1.
type Options struct {
	BufferSize    int           // events held in memory (default 1024)
	BatchSize     int           // events per sink write (default 100)
	FlushInterval time.Duration // longest an event waits for a full batch (default 1s)
	Workers       int           // goroutines writing to the sink (default 1)
	WriteTimeout  time.Duration // limit for one sink write in normal operation (default 5s)
	SampleRate    float64       // fraction of events to publish, clamped to [0, 1]
}

func (o Options) withDefaults() Options {
	if o.BufferSize < 1 {
		o.BufferSize = 1024
	}
	if o.BatchSize < 1 {
		o.BatchSize = 100
	}
	if o.FlushInterval <= 0 {
		o.FlushInterval = time.Second
	}
	if o.Workers < 1 {
		o.Workers = 1
	}
	if o.WriteTimeout <= 0 {
		o.WriteTimeout = 5 * time.Second
	}
	if o.SampleRate < 0 {
		o.SampleRate = 0
	}
	if o.SampleRate > 1 {
		o.SampleRate = 1
	}
	return o
}

// BufferedPublisher is the Publisher used by the gateway. It is safe for concurrent use.
//
// Failed sink writes are counted but not retried here: a retry loop against a down
// broker would only back the buffer up. The Kafka client library does its own
// bounded retries. A worker stuck in a write is released by WriteTimeout.
type BufferedPublisher struct {
	sink Sink
	opts Options
	rand func() float64 // replaced in tests

	ch   chan Event    // never closed, so a late Publish can never panic
	done chan struct{} // closed by Close
	wg   sync.WaitGroup

	closeOnce sync.Once
	closeCtx  context.Context // written once, before done is closed

	dropped atomic.Int64 // buffer full, or published after Close
	failed  atomic.Int64 // events lost because a sink write failed
}

// NewPublisher starts the workers and returns a publisher.
func NewPublisher(sink Sink, opts Options) *BufferedPublisher {
	opts = opts.withDefaults()
	p := &BufferedPublisher{
		sink: sink,
		opts: opts,
		rand: rand.Float64,
		ch:   make(chan Event, opts.BufferSize),
		done: make(chan struct{}),
	}
	p.wg.Add(opts.Workers)
	for i := 0; i < opts.Workers; i++ {
		go p.worker()
	}
	return p
}

// Publish samples the event and tries to buffer it. It never blocks.
func (p *BufferedPublisher) Publish(e Event) {
	select {
	case <-p.done:
		p.dropped.Add(1)
		return
	default:
	}
	// Sampled-out events are not "dropped": leaving them out is intended.
	if p.opts.SampleRate < 1 && p.rand() >= p.opts.SampleRate {
		return
	}
	select {
	case p.ch <- e:
	default:
		p.dropped.Add(1)
	}
}

// Dropped returns how many events were dropped (buffer full, or published after Close).
func (p *BufferedPublisher) Dropped() int64 { return p.dropped.Load() }

// Failed returns how many events were lost because a sink write failed.
func (p *BufferedPublisher) Failed() int64 { return p.failed.Load() }

// Close stops accepting events, lets the workers flush what is buffered, and waits
// for them until ctx expires. It is safe to call more than once. An event published
// at the very moment Close runs may be left unflushed.
func (p *BufferedPublisher) Close(ctx context.Context) error {
	p.closeOnce.Do(func() {
		p.closeCtx = ctx
		close(p.done)
	})

	finished := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(finished)
	}()
	select {
	case <-finished:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *BufferedPublisher) worker() {
	defer p.wg.Done()

	batch := make([]Event, 0, p.opts.BatchSize)
	ticker := time.NewTicker(p.opts.FlushInterval)
	defer ticker.Stop()

	flush := func(ctx context.Context) {
		if len(batch) == 0 {
			return
		}
		if err := p.sink.Write(ctx, batch); err != nil {
			p.failed.Add(int64(len(batch)))
		}
		batch = batch[:0]
	}
	flushTimed := func() {
		ctx, cancel := context.WithTimeout(context.Background(), p.opts.WriteTimeout)
		defer cancel() //time par ho gya toh cancel kr do cntx ko
		flush(ctx)
	}

	for {
		select {
		case e := <-p.ch:
			batch = append(batch, e)
			if len(batch) >= p.opts.BatchSize {
				flushTimed()
			}
		case <-ticker.C:
			flushTimed()
		case <-p.done:
			// Drain whatever is buffered, writing under the context given to Close.
			for {
				select {
				case e := <-p.ch:
					batch = append(batch, e)
					if len(batch) >= p.opts.BatchSize {
						flush(p.closeCtx)
					}
				default:
					flush(p.closeCtx)
					return
				}
			}
		}
	}
}

// RegisterMetrics exposes the two counters. Their values are read when Prometheus scrapes.
func (p *BufferedPublisher) RegisterMetrics(reg prometheus.Registerer) {
	reg.MustRegister(
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "events_dropped_total",
			Help: "Events dropped because the buffer was full or the publisher was closed.",
		}, func() float64 { return float64(p.dropped.Load()) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "events_write_failed_total",
			Help: "Events lost because a write to the sink failed.",
		}, func() float64 { return float64(p.failed.Load()) }),
	)
}
