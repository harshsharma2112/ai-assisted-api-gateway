package config

import (
	"errors"
	"fmt"
	"strings"
)

// Route maps a path prefix to an upstream service.
type Route struct {
	Name       string `json:"name"`
	PathPrefix string `json:"path_prefix"`
	Upstream   string `json:"upstream"`
}

// Config is the gateway's top-level configuration.
type Config struct {
	ListenAddr string  `json:"listen_addr"`
	Routes     []Route `json:"routes"`
}

// Validate reports whether the configuration is usable.
// Validate reports whether the configuration is usable.
func (c Config) Validate() error {
	if c.ListenAddr == "" {
		return errors.New("listen address is required")
	}
	if len(c.Routes) == 0 {
		return errors.New("at least one route is required")
	}
	for _, r := range c.Routes {
		if !strings.HasPrefix(r.PathPrefix, "/") {
			return fmt.Errorf("route %q: path_prefix must start with \"/\"", r.Name)
		}
	}
	return nil
}
