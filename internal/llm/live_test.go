package llm

import (
	"context"
	"os"
	"testing"
	"time"
)

// TestLive calls the real API once. It is skipped unless LLM_LIVE=1.
// The key comes from the environment; it is never written to a file or printed.
func TestLive(t *testing.T) {
	if os.Getenv("LLM_LIVE") != "1" {
		t.Skip("set LLM_LIVE=1 and ANTHROPIC_API_KEY to call the real API")
	}
	key := os.Getenv("ANTHROPIC_API_KEY")
	if key == "" {
		t.Fatal("ANTHROPIC_API_KEY is not set")
	}
	model := os.Getenv("LLM_MODEL")
	if model == "" {
		model = "claude-haiku-5-5"
	}
	c, err := NewClient(Config{APIKey: key, Model: model})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	exp, err := c.Explain(ctx, testInput)
	if err != nil {
		t.Fatalf("Explain() error: %v", err)
	}
	t.Logf("severity=%s cause=%q action=%q", exp.Severity, exp.LikelyCause, exp.SuggestedAction)
}
