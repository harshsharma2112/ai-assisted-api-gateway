package main

import (
	"context"
	"flag"
	"fmt"
	"log"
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

	//starting the server
	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,  //if request header is not complete withinh 5
		IdleTimeout:       60 * time.Second, //close the conenction
	}
	//Graceful shutdown
	//asking os to send sigterm if someone wanted to terminate the server
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.ListenAndServe()
	}()
	log.Printf("gateway listening on %s", cfg.ListenAddr)

	select {
	// CASE 1: Agar background server khud crash ho gaya!
	case err := <-errCh:
		log.Fatalf("server failed: %v", err)
		// CASE 2: Server bilkul sahi chal raha hai, par OS se Signal aa gaya (Ctrl + C)!

	case <-ctx.Done():
		log.Println("shutting down")
		//we made the • context banaya jiske upar 10 seconds ka alarm laga hua hai.
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel() // to release the resource

		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Printf("shutdown: %v", err)
			return
		}
		log.Println("stopped cleanly")
	}

}
