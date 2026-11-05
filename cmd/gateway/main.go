package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/breaker"
	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/config"
	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/events"
	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/middleware"
	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/proxy"
	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/ratelimit"
	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/router"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

// run wires everything together. It returns an error instead of exiting,
// so deferred calls (like stop) always run before main exits.
func run() error {
	configPath := flag.String("config", "config.local.json", "path to the config file")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	log.Printf("loaded %d routes from %s", len(cfg.Routes), *configPath)

	proxyHandler, err := proxy.New(cfg.Routes, proxy.Options{})
	if err != nil {
		return fmt.Errorf("build proxy: %w", err)
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	reg := prometheus.NewRegistry()
	metrics := middleware.NewMetrics(reg)

	// Order matters: request id first (so everything can log it), then the route is
	// resolved once, then logging and metrics (so rejected requests are still seen),
	// then the rate limiter, then the proxy.
	mws := []middleware.Middleware{
		middleware.RequestID,
		middleware.ResolveRoute(router.New(cfg.Routes)),
		middleware.Logging(logger),
		metrics.Middleware(),
	}

	if rl := cfg.RateLimit; rl != nil {
		limiter := ratelimit.NewTokenBucket(nil)
		mws = append(mws, middleware.RateLimit(limiter, ratelimit.Limit{Rate: rl.RatePerSecond, Burst: rl.Burst}))
		log.Printf("rate limit: %.2f requests/second, burst %d, per client and route", rl.RatePerSecond, rl.Burst)
	}
	if cb := cfg.CircuitBreaker; cb != nil {
		breakers := middleware.NewBreakers(cfg.Routes, breaker.Config{
			FailureThreshold: cb.FailureThreshold,
			OpenDuration:     time.Duration(cb.OpenSeconds * float64(time.Second)),
			MaxProbes:        cb.MaxProbes,
		}, nil)
		breakers.RegisterMetrics(reg)
		mws = append(mws, middleware.CircuitBreaker(breakers))
		log.Printf("circuit breaker: opens after %d failures, stays open %.1fs, %d probes", cb.FailureThreshold, cb.OpenSeconds, cb.MaxProbes)
	}
	if ev := cfg.Events; ev != nil {
		sink := events.NewKafkaSink(ev.Brokers, ev.Topic)
		pub := events.NewPublisher(sink, events.Options{SampleRate: ev.SampleRate})
		pub.RegisterMetrics(reg)
		mws = append(mws, middleware.Events(pub))
		// Runs when run() returns, which is after the server has stopped taking requests.
		defer func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := pub.Close(ctx); err != nil {
				log.Printf("events: flush on shutdown: %v", err)
			}
			if err := sink.Close(); err != nil {
				log.Printf("events: close sink: %v", err)
			}
		}()
		log.Printf("events: publishing to %v topic %q, sample rate %.2f", ev.Brokers, ev.Topic, ev.SampleRate)
	}
	gateway := middleware.Chain(proxyHandler, mws...)

	// /metrics is served directly and never proxied or counted.
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.Handle("/", gateway)

	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,  // max time for a client to send its request headers
		IdleTimeout:       60 * time.Second, // close keep-alive connections that sit unused
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	log.Printf("gateway listening on %s", ln.Addr())

	if err := serve(ctx, srv, ln, 10*time.Second); err != nil {
		return fmt.Errorf("serve: %w", err)
	}
	log.Println("stopped cleanly")
	return nil
}

// serve runs srv on ln until ctx is cancelled, then shuts down gracefully.
// In-flight requests get up to shutdownTimeout to finish.
func serve(ctx context.Context, srv *http.Server, ln net.Listener, shutdownTimeout time.Duration) error {
	// Buffered with size 1 so the goroutine can always finish, even if nobody reads the channel.
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ln)
	}()

	select {
	case err := <-errCh:
		// The server stopped on its own, before any shutdown signal.
		return err
	case <-ctx.Done():
		log.Println("shutting down")
		// Fresh context: ctx is already cancelled, so it can't give the shutdown a deadline.
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		return srv.Shutdown(shutdownCtx)
	}
}
