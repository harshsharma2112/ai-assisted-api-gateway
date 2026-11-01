package main

import (
	"flag"
	"fmt"
	"log"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/config"
)

func main() {
	configPath := flag.String("config", "config.local.json", "path to the config file")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
	fmt.Printf("loaded %d routes from %s\n", len(cfg.Routes), *configPath)
}
