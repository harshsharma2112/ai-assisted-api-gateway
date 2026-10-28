package config

import (
	"errors"
	"fmt"
	"net/url"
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
func (c Config) Validate() error {
	if c.ListenAddr == "" {
		return errors.New("listen address is required")
	}
	if len(c.Routes) == 0 {
		return errors.New("at least one route is required")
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
		if names[r.Name] { //name exist in map,by default value is fasle if its true then return error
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
