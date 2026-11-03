package breaker

import (
	"sync"
	"time"
)

// Clock lets tests control time.
type Clock interface {
	Now() time.Time
}

// SystemClock is the real clock.
type SystemClock struct{}

// Now returns the current time.
func (SystemClock) Now() time.Time {
	return time.Now()
}

// State is the breaker's state.
type State int

const (
	// Closed: requests flow normally and failures are counted.
	Closed State = iota
	// Open: requests are rejected without calling the upstream.
	Open
	// HalfOpen: a limited number of probe requests test whether the upstream recovered.
	HalfOpen
)

func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case Open:
		return "open"
	case HalfOpen:
		return "half-open"
	}
	return "unknown"
}

type Outcome int

const (
	//// Success: the upstream answered correctly (including 4xx).
	Success Outcome = iota
	//Failure: a 5xx response, a connection error or a timeout.
	Failure
	//says nothing about the upstream's health, for example a client cancel.
	Ignored
)

type Config struct {
	FailureThreshold int           // consecutive failures that open the breaker
	OpenDuration     time.Duration // how long to stay open before probing
	MaxProbes        int           // requests admitted in half-open; all must succeed to close
}

// Breaker is safe for concurrent use.
type Breaker struct {
	cfg   Config
	clock Clock

	mu         sync.Mutex
	state      State
	generation uint64    // bumped on every state change, so stale results can be dropped
	failures   int       // consecutive failures (closed state)
	openedAt   time.Time // when the breaker last opened
	probes     int       // probes admitted in the current half-open period
	successes  int       // probes that succeeded
}

func New(cfg Config, clock Clock) *Breaker {
	if clock == nil {
		clock = SystemClock{}
	}
	if cfg.FailureThreshold < 1 {
		cfg.FailureThreshold = 1
	}
	if cfg.MaxProbes < 1 {
		cfg.MaxProbes = 1
	}
	return &Breaker{
		cfg:   cfg,
		clock: clock,
	}
}

// Allow asks whether a request may go to the upstream. When ok is true, the caller
// must call done exactly once with the outcome. Extra calls to done are ignored.
func (b *Breaker) Allow() (done func(Outcome), ok bool) {
	now := b.clock.Now()
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case Open:
		if now.Sub(b.openedAt) < b.cfg.OpenDuration {
			return nil, false
		}
		b.setState(HalfOpen, now)
		fallthrough
	case HalfOpen:
		if b.probes >= b.cfg.MaxProbes {
			return nil, false
		}
		b.probes++
	}
	gen := b.generation
	var once sync.Once
	return func(o Outcome) {
		once.Do(func() { b.record(gen, o) })
	}, true

}

// State returns the current state. An open breaker is reported as open until the
// next request arrives and moves it to half-open.
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// record applies an outcome, unless the state changed since the request was admitted.
func (b *Breaker) record(gen uint64, o Outcome) {
	now := b.clock.Now()

	b.mu.Lock()
	defer b.mu.Unlock()

	if gen != b.generation {
		return // stale: this request describes an older situation
	}

	switch b.state {
	case Closed:
		switch o {
		case Success:
			b.failures = 0
		case Failure:
			b.failures++
			if b.failures >= b.cfg.FailureThreshold {
				b.setState(Open, now)
			}
		}
	case HalfOpen:
		switch o {
		case Success:
			b.successes++
			if b.successes >= b.cfg.MaxProbes {
				b.setState(Closed, now)
			}
		case Failure:
			b.setState(Open, now)
		case Ignored:
			b.probes-- // give the probe slot back
		}
	}
}

// setState changes state and resets the counters. The caller holds mu.
func (b *Breaker) setState(to State, now time.Time) {
	b.state = to
	b.generation++
	b.failures, b.probes, b.successes = 0, 0, 0
	if to == Open {
		b.openedAt = now
	}
}
