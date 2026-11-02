package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/config"
	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/proxy"
)

func main() {
	configPath := flag.String("config", "config.local.json", "path to the config file")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
	fmt.Printf("loaded %d routes from %s\n", len(cfg.Routes), *configPath)

	handler, err := proxy.New(cfg.Routes, proxy.Options{})
	if err != nil {
		log.Fatalf("build proxy: %v", err)
	}

	// Build the server. The timeouts protect it from slow or stuck clients.
	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,  // max time for a client to send its request headers
		IdleTimeout:       60 * time.Second, // close keep-alive connections that sit unused
	}

	// Graceful shutdown: ctx is cancelled on Ctrl+C or SIGTERM.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Open the port first, so a busy port fails right here and "listening" is never logged too early.
	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}

	// Serve in a goroutine. main owns it, and srv.Shutdown is its stop condition.
	// The channel has size 1 so the goroutine can always finish, even if nobody reads it.
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ln)
	}()
	log.Printf("gateway listening on %s", ln.Addr())

	select {
	case err := <-errCh:
		// The server stopped on its own, before any shutdown signal.
		log.Fatalf("server failed: %v", err)

	case <-ctx.Done():
		log.Println("shutting down")
		// Fresh context with a 10 second deadline. ctx is already cancelled, so it can't be reused.
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Printf("shutdown: %v", err)
			return
		}
		log.Println("stopped cleanly")
	}
}
