package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
)

const (
	defaultBaseURL   = "https://api.anthropic.com"
	anthropicVersion = "2023-06-01"
	maxResponseBytes = 1 << 20
)

// Config configures the client. Zero values mean the defaults noted below.
type Config struct {
	APIKey      string        // required; read it from an environment variable, never from a file in the repo
	Model       string        // required
	BaseURL     string        // default https://api.anthropic.com; must be https (plain http only for localhost)
	MaxTokens   int           // default 400
	Timeout     time.Duration // per attempt, default 10s
	MaxAttempts int           // default 3
	BackoffBase time.Duration // default 500ms
	BackoffMax  time.Duration // default 5s; also caps any Retry-After
	HTTPClient  *http.Client  // optional
}

// Client calls the Messages API. It is safe for concurrent use.
type Client struct {
	cfg   Config
	http  *http.Client
	sleep func(ctx context.Context, d time.Duration) error // replaced in tests
	rand  func() float64                                   // replaced in tests
}

var _ Explainer = (*Client)(nil)

// NewClient validates cfg and returns a client.
func NewClient(cfg Config) (*Client, error) {
	if cfg.APIKey == "" {
		return nil, errors.New("llm: API key is required")
	}
	if cfg.Model == "" {
		return nil, errors.New("llm: model is required")
	}
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultBaseURL
	}
	u, err := url.Parse(cfg.BaseURL)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("llm: invalid base URL %q", cfg.BaseURL)
	}
	if u.Scheme != "https" && !isLoopback(u.Hostname()) {
		return nil, errors.New("llm: base URL must use https (plain http is allowed only for localhost)")
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")

	if cfg.MaxTokens < 1 {
		cfg.MaxTokens = 400
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Second
	}
	if cfg.MaxAttempts < 1 {
		cfg.MaxAttempts = 3
	}
	if cfg.BackoffBase <= 0 {
		cfg.BackoffBase = 500 * time.Millisecond
	}
	if cfg.BackoffMax <= 0 {
		cfg.BackoffMax = 5 * time.Second
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{}
	}
	return &Client{cfg: cfg, http: hc, sleep: sleepCtx, rand: rand.Float64}, nil
}

func isLoopback(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

type message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type requestBody struct {
	Model     string    `json:"model"`
	MaxTokens int       `json:"max_tokens"`
	System    string    `json:"system"`
	Messages  []message `json:"messages"`
}

type responseBody struct {
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	StopReason string `json:"stop_reason"`
}

// Explain asks the model to explain a flagged window. The total time can reach about
// MaxAttempts * Timeout plus the backoffs, so callers must pass a context with a deadline.
func (c *Client) Explain(ctx context.Context, in Input) (Explanation, error) {
	prompt, err := buildUserPrompt(in)
	if err != nil {
		return Explanation{}, err
	}
	body, err := json.Marshal(requestBody{
		Model:     c.cfg.Model,
		MaxTokens: c.cfg.MaxTokens,
		System:    systemPrompt,
		Messages:  []message{{Role: "user", Content: prompt}},
	})
	if err != nil {
		return Explanation{}, fmt.Errorf("llm: build request: %w", err)
	}

	var lastErr error
	attempts := 0
	for attempts < c.cfg.MaxAttempts {
		attempts++
		text, err := c.callOnce(ctx, body)
		if err == nil {
			return parseExplanation(text)
		}
		lastErr = err
		if ctx.Err() != nil || !retryable(err) || attempts == c.cfg.MaxAttempts {
			break
		}
		if serr := c.sleep(ctx, c.backoff(attempts, retryAfterOf(err))); serr != nil {
			lastErr = serr
			break
		}
	}
	return Explanation{}, fmt.Errorf("llm: request failed after %d attempt(s): %w", attempts, lastErr)
}

func (c *Client) callOnce(ctx context.Context, body []byte) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.BaseURL+"/v1/messages", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("x-api-key", c.cfg.APIKey)
	req.Header.Set("anthropic-version", anthropicVersion)
	req.Header.Set("content-type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return "", fmt.Errorf("read response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", &statusError{
			Status:     resp.StatusCode,
			Message:    apiErrorMessage(data),
			RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
		}
	}

	var out responseBody
	if err := json.Unmarshal(data, &out); err != nil {
		return "", fmt.Errorf("%w: the response is not JSON", ErrInvalidOutput)
	}
	if out.StopReason == "max_tokens" {
		return "", fmt.Errorf("%w: the answer was cut off", ErrInvalidOutput)
	}
	for _, b := range out.Content {
		if b.Type == "text" {
			return b.Text, nil
		}
	}
	return "", fmt.Errorf("%w: the response has no text", ErrInvalidOutput)
}

// backoff returns how long to wait before the next attempt: exponential, with full
// jitter, never shorter than a Retry-After, and never longer than BackoffMax.
func (c *Client) backoff(attempt int, retryAfter time.Duration) time.Duration {
	d := c.cfg.BackoffBase
	for i := 1; i < attempt && d < c.cfg.BackoffMax; i++ {
		d *= 2
	}
	if d > c.cfg.BackoffMax {
		d = c.cfg.BackoffMax
	}
	d = time.Duration(c.rand() * float64(d))
	if retryAfter > d {
		d = retryAfter
	}
	if d > c.cfg.BackoffMax {
		d = c.cfg.BackoffMax
	}
	return d
}

type statusError struct {
	Status     int
	Message    string
	RetryAfter time.Duration
}

func (e *statusError) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("api returned status %d", e.Status)
	}
	return fmt.Sprintf("api returned status %d: %s", e.Status, e.Message)
}

func retryable(err error) bool {
	var se *statusError
	if errors.As(err, &se) {
		switch se.Status {
		case 408, 409, 429, 500, 502, 503, 504, 529:
			return true
		}
		return false
	}
	// Network errors and per-attempt timeouts are retried; an invalid answer is not.
	return !errors.Is(err, ErrInvalidOutput)
}

func retryAfterOf(err error) time.Duration {
	var se *statusError
	if errors.As(err, &se) {
		return se.RetryAfter
	}
	return 0
}

// parseRetryAfter reads the seconds form of the header. The HTTP-date form is ignored.
func parseRetryAfter(h string) time.Duration {
	secs, err := strconv.Atoi(strings.TrimSpace(h))
	if err != nil || secs <= 0 {
		return 0
	}
	if secs > 3600 {
		secs = 3600
	}
	return time.Duration(secs) * time.Second
}

// apiErrorMessage extracts a short, printable error type and message from an error body.
func apiErrorMessage(data []byte) string {
	var e struct {
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(data, &e) != nil {
		return ""
	}
	msg := strings.TrimSpace(e.Error.Type + ": " + e.Error.Message)
	msg = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return -1
		}
		return r
	}, msg)
	return truncateRunes(msg, 200)
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
