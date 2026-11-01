package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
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
	log.Printf("gateway listening on %s", cfg.ListenAddr)
	log.Fatal(srv.ListenAndServe())

}
