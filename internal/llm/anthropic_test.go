package llm

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const testKey = "test-key-123"

var testInput = Input{
	Route: "orders", WindowSeconds: 30, Total: 100, Errors: 40,
	ErrorRate: 0.4, Baseline: 0.02, P50Ms: 5, P95Ms: 250, Reason: "error rate above baseline",
}

const goodAnswer = `{"severity":"high","likely_cause":"The upstream is failing.","suggested_action":"Check the latest deploy."}`

func okBody(text string) string {
	b, _ := json.Marshal(map[string]any{
		"content":     []map[string]string{{"type": "text", "text": text}},
		"stop_reason": "end_turn",
	})
	return string(b)
}

const errBody = `{"type":"error","error":{"type":"overloaded_error","message":"busy"}}`

type step struct {
	status int
	header map[string]string
	body   string
}

// newServer answers with the given steps in order, repeating the last one, and counts requests.
func newServer(t *testing.T, steps ...step) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := int(n.Add(1)) - 1
		if i >= len(steps) {
			i = len(steps) - 1
		}
		s := steps[i]
		for k, v := range s.header {
			w.Header().Set(k, v)
		}
		w.WriteHeader(s.status)
		io.WriteString(w, s.body)
	}))
	t.Cleanup(srv.Close)
	return srv, &n
}

type sleepLog struct{ got []time.Duration }

func testClient(t *testing.T, baseURL string) (*Client, *sleepLog) {
	t.Helper()
	c, err := NewClient(Config{
		APIKey: testKey, Model: "test-model", BaseURL: baseURL,
		Timeout: time.Second, MaxAttempts: 3,
		BackoffBase: 100 * time.Millisecond, BackoffMax: 10 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	log := &sleepLog{}
	c.sleep = func(ctx context.Context, d time.Duration) error {
		log.got = append(log.got, d)
		return ctx.Err()
	}
	c.rand = func() float64 { return 0 }
	return c, log
}

func TestExplainRequestShape(t *testing.T) {
	type captured struct {
		method, path string
		header       http.Header
		body         []byte
	}
	got := make(chan captured, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got <- captured{r.Method, r.URL.Path, r.Header.Clone(), b}
		io.WriteString(w, okBody(goodAnswer))
	}))
	defer srv.Close()

	c, _ := testClient(t, srv.URL)
	exp, err := c.Explain(context.Background(), testInput)
	if err != nil {
		t.Fatalf("Explain() error: %v", err)
	}
	if exp.Severity != "high" || exp.LikelyCause != "The upstream is failing." {
		t.Errorf("explanation = %+v, want the parsed answer", exp)
	}

	req := <-got
	if req.method != http.MethodPost || req.path != "/v1/messages" {
		t.Errorf("request = %s %s, want POST /v1/messages", req.method, req.path)
	}
	if req.header.Get("x-api-key") != testKey || req.header.Get("anthropic-version") != "2023-06-01" ||
		req.header.Get("content-type") != "application/json" {
		t.Errorf("headers = %v, want x-api-key, anthropic-version 2023-06-01 and content-type json", req.header)
	}
	var body map[string]any
	if err := json.Unmarshal(req.body, &body); err != nil {
		t.Fatalf("request body is not JSON: %v", err)
	}
	if body["model"] != "test-model" || body["max_tokens"] != float64(400) {
		t.Errorf("body = %v, want model test-model and max_tokens 400", body)
	}
	if s, _ := body["system"].(string); s == "" {
		t.Error("the system prompt must be sent in the top-level system field")
	}
	msgs, _ := body["messages"].([]any)
	if len(msgs) != 1 {
		t.Fatalf("messages = %v, want exactly one user message", body["messages"])
	}
	m := msgs[0].(map[string]any)
	if m["role"] != "user" {
		t.Errorf("message role = %v, want user", m["role"])
	}
	var prompt map[string]any
	if err := json.Unmarshal([]byte(m["content"].(string)), &prompt); err != nil || prompt["route"] != "orders" {
		t.Errorf("message content = %v, want the JSON prompt for route orders", m["content"])
	}
}

func TestRetriesTransientThenSucceeds(t *testing.T) {
	srv, n := newServer(t, step{status: 529, body: errBody}, step{status: 200, body: okBody(goodAnswer)})
	c, sleeps := testClient(t, srv.URL)

	if _, err := c.Explain(context.Background(), testInput); err != nil {
		t.Fatalf("Explain() error: %v", err)
	}
	if n.Load() != 2 || len(sleeps.got) != 1 {
		t.Errorf("attempts = %d, sleeps = %d, want 2 attempts and 1 sleep", n.Load(), len(sleeps.got))
	}
}

func TestRetryAfterIsHonouredAndCapped(t *testing.T) {
	tests := []struct {
		name       string
		retryAfter string
		want       time.Duration
	}{
		{"honoured", "2", 2 * time.Second},
		{"capped at BackoffMax", "3600", 10 * time.Second},
		{"garbage is ignored", "soon", 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv, _ := newServer(t,
				step{status: 429, header: map[string]string{"Retry-After": tt.retryAfter}, body: errBody},
				step{status: 200, body: okBody(goodAnswer)})
			c, sleeps := testClient(t, srv.URL)

			if _, err := c.Explain(context.Background(), testInput); err != nil {
				t.Fatalf("Explain() error: %v", err)
			}
			if len(sleeps.got) != 1 || sleeps.got[0] != tt.want {
				t.Errorf("sleeps = %v, want [%v]", sleeps.got, tt.want)
			}
		})
	}
}

func TestBackoffGrowsAndIsCapped(t *testing.T) {
	c, err := NewClient(Config{APIKey: "k", Model: "m", BaseURL: "http://127.0.0.1:1",
		BackoffBase: 100 * time.Millisecond, BackoffMax: 500 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	c.rand = func() float64 { return 1 } // the longest wait jitter can produce
	want := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond,
		500 * time.Millisecond, 500 * time.Millisecond}
	for i, w := range want {
		if got := c.backoff(i+1, 0); got != w {
			t.Errorf("backoff(attempt %d) = %v, want %v", i+1, got, w)
		}
	}
	c.rand = func() float64 { return 0.5 }
	if got := c.backoff(2, 0); got != 100*time.Millisecond {
		t.Errorf("backoff(2) with jitter 0.5 = %v, want 100ms (half of 200ms)", got)
	}
}

func TestGivesUpAfterMaxAttempts(t *testing.T) {
	srv, n := newServer(t, step{status: 500, body: errBody})
	c, sleeps := testClient(t, srv.URL)

	_, err := c.Explain(context.Background(), testInput)
	if err == nil {
		t.Fatal("Explain() error = nil, want a failure after the attempts ran out")
	}
	var se *statusError
	if !errors.As(err, &se) || se.Status != 500 {
		t.Errorf("error = %v, want it to wrap a status 500 error", err)
	}
	if n.Load() != 3 || len(sleeps.got) != 2 {
		t.Errorf("attempts = %d, sleeps = %d, want 3 attempts and 2 sleeps", n.Load(), len(sleeps.got))
	}
}

func TestDoesNotRetryClientErrors(t *testing.T) {
	for _, status := range []int{400, 401, 403, 404} {
		srv, n := newServer(t, step{status: status, body: errBody})
		c, sleeps := testClient(t, srv.URL)

		if _, err := c.Explain(context.Background(), testInput); err == nil {
			t.Errorf("status %d: error = nil, want an error", status)
		}
		if n.Load() != 1 || len(sleeps.got) != 0 {
			t.Errorf("status %d: attempts = %d, sleeps = %d, want 1 attempt and no sleep", status, n.Load(), len(sleeps.got))
		}
	}
}

func TestInvalidOutputIsNotRetried(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{"prose instead of JSON", okBody("I cannot help with that.")},
		{"cut off by the token limit", `{"content":[{"type":"text","text":"` + strings.ReplaceAll(goodAnswer, `"`, `\"`) + `"}],"stop_reason":"max_tokens"}`},
		{"no text block", `{"content":[],"stop_reason":"end_turn"}`},
		{"response is not JSON", "<html>oops</html>"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv, n := newServer(t, step{status: 200, body: tt.body})
			c, _ := testClient(t, srv.URL)

			_, err := c.Explain(context.Background(), testInput)
			if !errors.Is(err, ErrInvalidOutput) {
				t.Errorf("error = %v, want ErrInvalidOutput", err)
			}
			if n.Load() != 1 {
				t.Errorf("attempts = %d, want 1: an invalid answer must not be retried", n.Load())
			}
		})
	}
}

func TestContextCancelStopsRetries(t *testing.T) {
	srv, n := newServer(t, step{status: 500, body: errBody})
	c, _ := testClient(t, srv.URL)
	ctx, cancel := context.WithCancel(context.Background())
	c.sleep = func(ctx context.Context, d time.Duration) error {
		cancel()
		return ctx.Err()
	}

	_, err := c.Explain(ctx, testInput)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("error = %v, want it to wrap context.Canceled", err)
	}
	if n.Load() != 1 {
		t.Errorf("attempts = %d, want 1 after the context was cancelled", n.Load())
	}
}

func TestPerAttemptTimeoutIsRetried(t *testing.T) {
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		// Read the body first: the server only notices that the client went away after that.
		io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second): // safety net, so a mistake can never hang the suite
		}
	}))
	defer srv.Close()

	c, sleeps := testClient(t, srv.URL)
	c.cfg.Timeout = 50 * time.Millisecond
	c.cfg.MaxAttempts = 2

	_, err := c.Explain(context.Background(), testInput)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("error = %v, want it to wrap context.DeadlineExceeded", err)
	}
	if n.Load() != 2 || len(sleeps.got) != 1 {
		t.Errorf("attempts = %d, sleeps = %d, want 2 attempts and 1 sleep", n.Load(), len(sleeps.got))
	}
}

func TestAPIKeyNeverAppearsInErrors(t *testing.T) {
	srv, _ := newServer(t, step{status: 401, body: `{"type":"error","error":{"type":"authentication_error","message":"invalid x-api-key"}}`})
	c, _ := testClient(t, srv.URL)

	_, err := c.Explain(context.Background(), testInput)
	if err == nil || strings.Contains(err.Error(), testKey) {
		t.Errorf("error = %v, want an error that does not contain the key", err)
	}
}

func TestNewClientValidation(t *testing.T) {
	tests := []struct {
		name    string
		cfg     Config
		wantErr bool
	}{
		{"valid", Config{APIKey: "k", Model: "m"}, false},
		{"no key", Config{Model: "m"}, true},
		{"no model", Config{APIKey: "k"}, true},
		{"plain http to a remote host", Config{APIKey: "k", Model: "m", BaseURL: "http://example.com"}, true},
		{"plain http to localhost", Config{APIKey: "k", Model: "m", BaseURL: "http://localhost:8080"}, false},
		{"plain http to a loopback address", Config{APIKey: "k", Model: "m", BaseURL: "http://127.0.0.1:8080"}, false},
		{"https is fine", Config{APIKey: "k", Model: "m", BaseURL: "https://example.com"}, false},
		{"not a URL", Config{APIKey: "k", Model: "m", BaseURL: "::::"}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewClient(tt.cfg)
			if (err != nil) != tt.wantErr {
				t.Errorf("NewClient() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}
