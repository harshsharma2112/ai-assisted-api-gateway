package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/analyzer"
	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/breaker"
	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/llm"
	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/ratelimit"
	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/verdict"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	brokers := flag.String("brokers", "localhost:19092", "comma-separated Kafka brokers")
	topic := flag.String("topic", "gateway.requests", "topic with the gateway's request events")
	group := flag.String("group", "analyzer", "consumer group id")
	window := flag.Duration("window", 30*time.Second, "length of one analysis window")
	warmup := flag.Int("warmup-windows", 3, "windows used to learn the baseline before flagging")
	minReq := flag.Int("min-requests", 20, "ignore windows with fewer requests than this")
	minRate := flag.Float64("min-error-rate", 0.05, "never flag below this error rate")
	factor := flag.Float64("factor", 3, "flag when the error rate is at least this many times the baseline")
	alpha := flag.Float64("alpha", 0.2, "weight of the newest window in the baseline")
	verdictTTL := flag.Duration("verdict-ttl", 0, "how long a verdict lives; 0 means two windows")
	llmModel := flag.String("llm-model", "claude-haiku-5-5", "model used to explain flagged windows")
	llmCalls := flag.Float64("llm-calls-per-minute", 6, "average model calls allowed per minute")
	redisAddr := flag.String("redis", "", "Redis address for verdicts, for example localhost:6379; empty means verdicts are only logged")
	llmBurst := flag.Int("llm-burst", 3, "model calls allowed in a burst")
	flag.Parse()

	if *window <= 0 {
		return errors.New("-window must be greater than 0")
	}
	if *llmCalls <= 0 || *llmBurst < 1 {
		return errors.New("-llm-calls-per-minute must be greater than 0 and -llm-burst at least 1")
	}
	ttl := *verdictTTL
	if ttl <= 0 {
		ttl = 2 * *window
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	src := analyzer.NewKafkaSource(strings.Split(*brokers, ","), *topic, *group)
	defer func() {
		if err := src.Close(); err != nil {
			logger.Warn("closing the Kafka reader", "error", err)
		}
	}()

	var store analyzer.VerdictStore = analyzer.LogStore{Logger: logger}
	if *redisAddr != "" {
		rs := verdict.NewRedisStore(*redisAddr)
		defer func() {
			if err := rs.Close(); err != nil {
				logger.Warn("closing the Redis client", "error", err)
			}
		}()
		store = analyzer.MultiStore{analyzer.LogStore{Logger: logger}, rs}
		logger.Info("verdicts go to Redis and the log", "redis", *redisAddr)
	}

	reporter := analyzer.NewReporter(analyzer.ReporterConfig{
		Store:         store,
		Explainer:     buildExplainer(logger, *llmModel, *llmCalls, *llmBurst),
		TTL:           ttl,
		WindowSeconds: window.Seconds(),
		Logger:        logger,
	})
	defer func() {
		cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := reporter.Close(cctx); err != nil {
			logger.Warn("closing the reporter", "error", err)
		}
	}()

	logWindows := logResults(logger)
	handle := func(ctx context.Context, results []analyzer.WindowResult) {
		logWindows(ctx, results)
		reporter.Handle(ctx, results)
	}

	ticker := time.NewTicker(*window)
	defer ticker.Stop()

	loop := &analyzer.Loop{
		Source: src,
		Tick:   ticker.C,
		Detector: analyzer.NewDetector(analyzer.DetectorConfig{
			Alpha: *alpha, WarmupWindows: *warmup, MinRequests: *minReq, MinErrorRate: *minRate, Factor: *factor,
		}),
		Handle: handle,
		Logger: logger,
	}

	logger.Info("analyzer started", "brokers", *brokers, "topic", *topic, "group", *group,
		"window", *window, "verdict_ttl", ttl)
	if err := loop.Run(ctx); err != nil {
		return err
	}
	logger.Info("analyzer stopped")
	return nil
}

// buildExplainer returns nil (no explanations) when there is no API key. The key is read
// from the environment only; it is never a flag, so it cannot end up in shell history.
func buildExplainer(logger *slog.Logger, model string, callsPerMinute float64, burst int) llm.Explainer {
	key := os.Getenv("ANTHROPIC_API_KEY")
	if key == "" {
		logger.Info("ANTHROPIC_API_KEY is not set: verdicts will have no explanation")
		return nil
	}
	client, err := llm.NewClient(llm.Config{APIKey: key, Model: model})
	if err != nil {
		logger.Warn("explanations are disabled", "error", err)
		return nil
	}
	logger.Info("explanations are enabled", "model", model, "calls_per_minute", callsPerMinute, "burst", burst)
	return &llm.Guard{
		Inner:   client,
		Limiter: ratelimit.NewTokenBucket(nil),
		Limit:   ratelimit.Limit{Rate: callsPerMinute / 60, Burst: burst},
		Breaker: breaker.New(breaker.Config{FailureThreshold: 3, OpenDuration: time.Minute, MaxProbes: 1}, nil),
	}
}

func logResults(logger *slog.Logger) analyzer.Handler {
	return func(ctx context.Context, results []analyzer.WindowResult) {
		for _, r := range results {
			level := slog.LevelInfo
			if r.Result.Flagged {
				level = slog.LevelWarn
			}
			logger.Log(ctx, level, "window",
				"route", r.Stats.Route,
				"total", r.Stats.Total,
				"errors", r.Stats.Errors,
				"error_rate", r.Result.ErrorRate,
				"baseline", r.Result.Baseline,
				"p95_ms", r.Stats.QuantileMs(0.95),
				"flagged", r.Result.Flagged,
				"reason", r.Result.Reason,
			)
		}
	}
}
