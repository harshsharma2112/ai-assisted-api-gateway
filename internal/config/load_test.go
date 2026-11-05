package config

import (
	"os"
	"path/filepath"
	"testing"
)

const validJSON = `{
  "listen_addr": ":8080",
  "routes": [
    {"name": "orders", "path_prefix": "/orders", "upstream": "http://localhost:9001"},
    {"name": "users", "path_prefix": "/users", "upstream": "http://localhost:9002"}
  ]
}`

// helper funct to cretae a dummy file
// Before your actual test can check if Load() works, it needs a real file on the hard drive to read from.
//
//	Without this helper,
//	you would have to write 5–6 lines of messy file setup code inside every single test case.
func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadValid(t *testing.T) {
	cfg, err := Load(writeConfig(t, validJSON))
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if cfg.ListenAddr != ":8080" {
		t.Errorf("ListenAddr = %q, want %q", cfg.ListenAddr, ":8080")
	}
	if len(cfg.Routes) != 2 {
		t.Errorf("len(Routes) = %d, want 2", len(cfg.Routes))
	}

}

// cretaing differnt scenerio of dummy file and paasimg that in load main function
func TestLoadErrors(t *testing.T) {
	tests := []struct {
		name    string
		content string
	}{
		{
			name:    "broken json",
			content: `{"listen_addr": ":8080", "routes": [`,
		},
		{
			name:    "valid json but invalid config",
			content: `{"listen_addr": "", "routes": []}`,
		},
		{
			name: "unknown field",
			content: `{
                       "listen_addr": ":8080",
                        "listen_adr": ":9090",
                        "routes": [
                       {"name": "orders", "path_prefix": "/orders", "upstream": "http://localhost:9001"}
                    ]
           }`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Load(writeConfig(t, tt.content))
			if err == nil {
				t.Errorf("Load() error = nil, want an error")
			}
		})
	}
}

func TestLoadMissingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nope.json")
	if _, err := Load(path); err == nil {
		t.Errorf("Load(%q) error = nil, want an error", path)
	}
}

func TestLoadRateLimit(t *testing.T) {
	content := `{
  "listen_addr": ":8080",
  "rate_limit": {"rate_per_second": 5, "burst": 10},
  "routes": [
    {"name": "orders", "path_prefix": "/orders", "upstream": "http://localhost:9001"}
  ]
}`
	cfg, err := Load(writeConfig(t, content))
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if cfg.RateLimit == nil || cfg.RateLimit.RatePerSecond != 5 || cfg.RateLimit.Burst != 10 {
		t.Errorf("RateLimit = %+v, want {5 10}", cfg.RateLimit)
	}
}

func TestLoadEvents(t *testing.T) {
	content := `{
  "listen_addr": ":8080",
  "events": {"brokers": ["localhost:19092"], "topic": "gateway.requests", "sample_rate": 0.5},
  "routes": [
    {"name": "orders", "path_prefix": "/orders", "upstream": "http://localhost:9001"}
  ]
}`
	cfg, err := Load(writeConfig(t, content))
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if cfg.Events == nil || cfg.Events.Topic != "gateway.requests" || cfg.Events.SampleRate != 0.5 || len(cfg.Events.Brokers) != 1 {
		t.Errorf("Events = %+v, want topic gateway.requests, rate 0.5, one broker", cfg.Events)
	}
}
