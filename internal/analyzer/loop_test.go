package analyzer

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"
)

type fakeSource struct {
	in      chan Msg
	entered chan struct{} // a signal each time the loop's reader starts waiting for a message

	mu         sync.Mutex
	commits    [][]Msg
	commitErrs []error // returned by the next Commit calls, in order
	committed  chan struct{}
}

func newFakeSource() *fakeSource {
	return &fakeSource{in: make(chan Msg), entered: make(chan struct{}), committed: make(chan struct{}, 10)}
}

func (f *fakeSource) Fetch(ctx context.Context) (Msg, error) {
	select {
	case f.entered <- struct{}{}:
	case <-ctx.Done():
		return Msg{}, ctx.Err()
	}
	select {
	case m := <-f.in:
		return m, nil
	case <-ctx.Done():
		return Msg{}, ctx.Err()
	}
}

func (f *fakeSource) Commit(ctx context.Context, msgs ...Msg) error {
	f.mu.Lock()
	f.commits = append(f.commits, append([]Msg(nil), msgs...))
	var err error
	if len(f.commitErrs) > 0 {
		err = f.commitErrs[0]
		f.commitErrs = f.commitErrs[1:]
	}
	f.mu.Unlock()
	f.committed <- struct{}{}
	return err
}

func (f *fakeSource) commitCalls() [][]Msg {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([][]Msg(nil), f.commits...)
}

func (f *fakeSource) failNextCommits(errs ...error) {
	f.mu.Lock()
	f.commitErrs = errs
	f.mu.Unlock()
}

type harness struct {
	t       *testing.T
	src     *fakeSource
	tick    chan time.Time
	handled chan []WindowResult
	cancel  context.CancelFunc
	done    chan error
}

var loopCfg = DetectorConfig{Alpha: 0.5, WarmupWindows: 1, MinRequests: 5, MinErrorRate: 0.05, Factor: 3}

func startLoop(t *testing.T) *harness {
	t.Helper()
	h := &harness{
		t:       t,
		src:     newFakeSource(),
		tick:    make(chan time.Time),
		handled: make(chan []WindowResult, 10),
		done:    make(chan error, 1),
	}
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	t.Cleanup(cancel)

	loop := &Loop{
		Source:   h.src,
		Tick:     h.tick,
		Detector: NewDetector(loopCfg),
		Handle:   func(_ context.Context, r []WindowResult) { h.handled <- r },
	}
	go func() { h.done <- loop.Run(ctx) }()
	h.waitEntered()
	return h
}

func (h *harness) waitEntered() {
	h.t.Helper()
	select {
	case <-h.src.entered:
	case <-time.After(2 * time.Second):
		h.t.Fatal("the loop never asked the source for a message")
	}
}

// feed delivers messages one by one. When it returns, the loop has taken all of them.
func (h *harness) feed(msgs ...Msg) {
	h.t.Helper()
	for _, m := range msgs {
		select {
		case h.src.in <- m:
		case <-time.After(2 * time.Second):
			h.t.Fatal("the source did not accept a message")
		}
		h.waitEntered() // the next Fetch started, so the loop has taken this message
	}
}

func (h *harness) fireTick() {
	h.t.Helper()
	select {
	case h.tick <- time.Now():
	case <-time.After(2 * time.Second):
		h.t.Fatal("the loop did not accept a tick")
	}
}

func (h *harness) nextHandled() []WindowResult {
	h.t.Helper()
	select {
	case r := <-h.handled:
		return r
	case <-time.After(2 * time.Second):
		h.t.Fatal("the handler was not called")
		return nil
	}
}

func (h *harness) waitCommit() {
	h.t.Helper()
	select {
	case <-h.src.committed:
	case <-time.After(2 * time.Second):
		h.t.Fatal("offsets were not committed")
	}
}

func ev(partition int, offset int64, route string, status int) Msg {
	return Msg{
		Partition: partition,
		Offset:    offset,
		Value:     []byte(fmt.Sprintf(`{"route":%q,"status":%d,"latency_ms":2}`, route, status)),
	}
}

func TestLoopFlagsSpikeAndCommitsAtWindowBoundary(t *testing.T) {
	h := startLoop(t)

	var normal []Msg
	for i := 0; i < 10; i++ {
		normal = append(normal, ev(0, int64(i), "orders", 200))
	}
	h.feed(normal...)
	if got := len(h.src.commitCalls()); got != 0 {
		t.Fatalf("commits before the first tick = %d, want 0", got)
	}

	h.fireTick()
	res := h.nextHandled()
	if len(res) != 1 || res[0].Result.Flagged || res[0].Stats.Total != 10 {
		t.Fatalf("first window = %+v, want one unflagged route with 10 events (warm-up)", res)
	}
	h.waitCommit()
	calls := h.src.commitCalls()
	if len(calls) != 1 || len(calls[0]) != 1 || calls[0][0].Offset != 9 {
		t.Fatalf("commits = %+v, want one commit of partition 0 offset 9", calls)
	}

	var spike []Msg
	for i := 10; i < 20; i++ {
		status := 200
		if i < 15 {
			status = 502
		}
		spike = append(spike, ev(0, int64(i), "orders", status))
	}
	h.feed(spike...)
	h.fireTick()
	res = h.nextHandled()
	if len(res) != 1 || !res[0].Result.Flagged {
		t.Fatalf("second window = %+v, want it flagged (50%% errors against a 0%% baseline)", res)
	}
	h.waitCommit()
	calls = h.src.commitCalls()
	if len(calls) != 2 || calls[1][0].Offset != 19 {
		t.Fatalf("commits = %+v, want a second commit of offset 19", calls)
	}
}

func TestCommitsNewestOffsetPerPartition(t *testing.T) {
	h := startLoop(t)
	h.feed(ev(0, 5, "orders", 200), ev(1, 7, "orders", 200), ev(0, 6, "orders", 200))

	h.fireTick()
	h.nextHandled()
	h.waitCommit()

	calls := h.src.commitCalls()
	if len(calls) != 1 || len(calls[0]) != 2 {
		t.Fatalf("commits = %+v, want one commit of two messages", calls)
	}
	msgs := calls[0]
	sort.Slice(msgs, func(i, j int) bool { return msgs[i].Partition < msgs[j].Partition })
	if msgs[0].Partition != 0 || msgs[0].Offset != 6 || msgs[1].Partition != 1 || msgs[1].Offset != 7 {
		t.Errorf("committed %+v, want partition 0 offset 6 and partition 1 offset 7", msgs)
	}
}

func TestMalformedMessageIsSkippedButCommitted(t *testing.T) {
	h := startLoop(t)
	h.feed(ev(0, 1, "orders", 200), Msg{Partition: 0, Offset: 2, Value: []byte("not json")})

	h.fireTick()
	res := h.nextHandled()
	if len(res) != 1 || res[0].Stats.Total != 1 {
		t.Fatalf("window = %+v, want one route counting only the valid event", res)
	}
	h.waitCommit()
	calls := h.src.commitCalls()
	if len(calls) != 1 || calls[0][0].Offset != 2 {
		t.Errorf("commits = %+v, want offset 2 committed so the bad message is not replayed", calls)
	}
}

func TestCommitFailureIsRetriedAtNextWindow(t *testing.T) {
	h := startLoop(t)
	h.src.failNextCommits(errors.New("broker down"))
	h.feed(ev(0, 1, "orders", 200))

	h.fireTick()
	h.nextHandled()
	h.waitCommit() // first attempt, fails

	h.fireTick() // an empty window: nothing to judge, but the commit is retried
	h.waitCommit()

	calls := h.src.commitCalls()
	if len(calls) != 2 || len(calls[1]) != 1 || calls[1][0].Offset != 1 {
		t.Fatalf("commits = %+v, want the second attempt to commit offset 1 again", calls)
	}
}

func TestStopsOnCancelWithoutCommitting(t *testing.T) {
	before := runtime.NumGoroutine()
	h := startLoop(t)
	h.feed(ev(0, 1, "orders", 200), ev(0, 2, "orders", 200), ev(0, 3, "orders", 200))

	h.cancel()
	select {
	case err := <-h.done:
		if err != nil {
			t.Errorf("Run() error = %v, want nil on cancellation", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancel")
	}

	if got := len(h.src.commitCalls()); got != 0 {
		t.Errorf("commits = %d, want 0: the unfinished window must replay after a restart", got)
	}
	waitGoroutines(t, before)
}

type errSource struct{ err error }

func (e errSource) Fetch(context.Context) (Msg, error)   { return Msg{}, e.err }
func (e errSource) Commit(context.Context, ...Msg) error { return nil }

func TestRunReturnsSourceError(t *testing.T) {
	boom := errors.New("boom")
	loop := &Loop{Source: errSource{err: boom}, Tick: make(chan time.Time), Detector: NewDetector(DetectorConfig{})}

	done := make(chan error, 1)
	go func() { done <- loop.Run(context.Background()) }()

	select {
	case err := <-done:
		if !errors.Is(err, boom) {
			t.Errorf("Run() error = %v, want it to wrap %v", err, boom)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return when the source failed")
	}
}

func waitGoroutines(t *testing.T, before int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= before {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Errorf("goroutines = %d, want %d or fewer: Run left a goroutine behind", runtime.NumGoroutine(), before)
}
