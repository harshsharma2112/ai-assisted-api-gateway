package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
)

// Route maps a path prefix to an upstream service.
type Route struct {
	Name       string `json:"name"`
	PathPrefix string `json:"path_prefix"`
	Upstream   string `json:"upstream"`
}

// CircuitBreaker configures the per-route circuit breaker. It is optional.
type CircuitBreaker struct {
	FailureThreshold int     `json:"failure_threshold"`
	OpenSeconds      float64 `json:"open_seconds"`
	MaxProbes        int     `json:"max_probes"`
}

// RateLimit configures per-client rate limiting. It is optional.
type RateLimit struct {
	RatePerSecond float64 `json:"rate_per_second"`
	Burst         int     `json:"burst"`
}

// Events configures publishing of request events to Kafka. It is optional.
type Events struct {
	Brokers    []string `json:"brokers"`
	Topic      string   `json:"topic"`
	SampleRate float64  `json:"sample_rate"`
}

// Mitigation configures the gateway's reaction to the analyzer's verdicts. It is optional.
type Mitigation struct {
	Enabled             bool    `json:"enabled"` // the kill switch: false turns mitigation off without removing the section
	RedisAddr           string  `json:"redis_addr"`
	Factor              float64 `json:"factor"`                // an elevated route gets base limit times this, 0 < factor < 1
	MinRatePerSecond    float64 `json:"min_rate_per_second"`   // the tightened rate never goes below this
	MinBurst            int     `json:"min_burst"`             // the tightened burst never goes below this
	RefreshSeconds      float64 `json:"refresh_seconds"`       // how often verdicts are read from Redis
	MaxStalenessSeconds float64 `json:"max_staleness_seconds"` // verdicts are ignored when the last read is older than this
}

// Config is the gateway's top-level configuration.
type Config struct {
	ListenAddr     string          `json:"listen_addr"`
	RateLimit      *RateLimit      `json:"rate_limit,omitempty"`
	CircuitBreaker *CircuitBreaker `json:"circuit_breaker,omitempty"`
	Events         *Events         `json:"events,omitempty"`
	Mitigation     *Mitigation     `json:"mitigation,omitempty"`
	Routes         []Route         `json:"routes"`
}

// Validate reports whether the configuration is usable.
func (c Config) Validate() error {
	if c.ListenAddr == "" {
		return errors.New("listen address is required")
	}
	if len(c.Routes) == 0 {
		return errors.New("at least one route is required")
	}
	if rl := c.RateLimit; rl != nil {
		if rl.RatePerSecond <= 0 {
			return errors.New("rate_limit.rate_per_second must be greater than 0")
		}
		if rl.Burst < 1 {
			return errors.New("rate_limit.burst must be at least 1")
		}
	}
	if cb := c.CircuitBreaker; cb != nil {
		if cb.FailureThreshold < 1 {
			return errors.New("circuit_breaker.failure_threshold must be at least 1")
		}
		if cb.OpenSeconds <= 0 {
			return errors.New("circuit_breaker.open_seconds must be greater than 0")
		}
		if cb.MaxProbes < 1 {
			return errors.New("circuit_breaker.max_probes must be at least 1")
		}
	}
	if ev := c.Events; ev != nil {
		if len(ev.Brokers) == 0 {
			return errors.New("events.brokers must list at least one broker")
		}
		for _, b := range ev.Brokers {
			if b == "" {
				return errors.New("events.brokers must not contain an empty address")
			}
		}
		if ev.Topic == "" {
			return errors.New("events.topic is required")
		}
		if ev.SampleRate <= 0 || ev.SampleRate > 1 {
			return errors.New("events.sample_rate must be greater than 0 and at most 1")
		}
	}
	if m := c.Mitigation; m != nil && m.Enabled {
		if c.RateLimit == nil {
			return errors.New("mitigation needs a rate_limit section: there is no limit to tighten without one")
		}
		if strings.TrimSpace(m.RedisAddr) == "" {
			return errors.New("mitigation.redis_addr is required")
		}
		if !(m.Factor > 0 && m.Factor < 1) {
			return errors.New("mitigation.factor must be greater than 0 and less than 1")
		}
		if m.MinRatePerSecond <= 0 {
			return errors.New("mitigation.min_rate_per_second must be greater than 0")
		}
		if m.MinBurst < 1 {
			return errors.New("mitigation.min_burst must be at least 1")
		}
		if m.RefreshSeconds <= 0 {
			return errors.New("mitigation.refresh_seconds must be greater than 0")
		}
		if m.MaxStalenessSeconds < m.RefreshSeconds {
			return errors.New("mitigation.max_staleness_seconds must be at least refresh_seconds")
		}
	}

	names := make(map[string]bool)
	prefixes := make(map[string]bool)
	for _, r := range c.Routes {
		if !strings.HasPrefix(r.PathPrefix, "/") {
			return fmt.Errorf("route %q: path_prefix must start with \"/\"", r.Name)
		}
		u, err := url.Parse(r.Upstream)
		if err != nil {
			return fmt.Errorf("route %q: invalid upstream %q: %w", r.Name, r.Upstream, err)
		}
		if u.Scheme != "http" && u.Scheme != "https" {
			return fmt.Errorf("route %q: upstream scheme must be http or https", r.Name)
		}
		if u.Host == "" {
			return fmt.Errorf("route %q: upstream must have a host", r.Name)
		}
		if names[r.Name] {
			return fmt.Errorf("duplicate route name %q", r.Name)
		}
		names[r.Name] = true
		if prefixes[r.PathPrefix] {
			return fmt.Errorf("route %q: duplicate path_prefix %q", r.Name, r.PathPrefix)
		}
		prefixes[r.PathPrefix] = true
	}
	return nil
}

// Right now, you have code that can validate a configuration if it is already loaded into your computer's memory.
// But when your application first turns on (startup), that configuration is just sitting inside a text file (config.json) on the hard drive.
// The Load(path) function is the missing bridge.
//
//	Its job is to go to the hard drive, read the file, turn the text into Go structures, and double-check it.
//
// Load reads, parses and validates the config file at path.
func Load(path string) (Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return Config{}, fmt.Errorf("open config: %w", err)
	}
	defer f.Close()

	// A decoder reads the stream directly, and DisallowUnknownFields makes a typo in the file an error.
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()

	var cfg Config
	if err := dec.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("parse config %q: %w", path, err)
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, fmt.Errorf("invalid config %q: %w", path, err)
	}
	return cfg, nil
}
