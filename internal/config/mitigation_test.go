package config

import "testing"

func goodMitigation() *Mitigation {
	return &Mitigation{
		Enabled: true, RedisAddr: "localhost:6379", Factor: 0.25,
		MinRatePerSecond: 5, MinBurst: 5, RefreshSeconds: 2, MaxStalenessSeconds: 10,
	}
}

func TestValidateMitigation(t *testing.T) {
	tests := []struct {
		name        string
		mutate      func(*Mitigation)
		noRateLimit bool
		wantErr     bool
	}{
		{name: "valid"},
		{name: "kill switch off needs nothing else", mutate: func(m *Mitigation) { *m = Mitigation{Enabled: false} }, noRateLimit: true},
		{name: "needs a rate limit", noRateLimit: true, wantErr: true},
		{name: "missing redis address", mutate: func(m *Mitigation) { m.RedisAddr = " " }, wantErr: true},
		{name: "factor zero", mutate: func(m *Mitigation) { m.Factor = 0 }, wantErr: true},
		{name: "factor negative", mutate: func(m *Mitigation) { m.Factor = -0.5 }, wantErr: true},
		{name: "factor one would not tighten", mutate: func(m *Mitigation) { m.Factor = 1 }, wantErr: true},
		{name: "factor above one would loosen", mutate: func(m *Mitigation) { m.Factor = 1.5 }, wantErr: true},
		{name: "min rate zero", mutate: func(m *Mitigation) { m.MinRatePerSecond = 0 }, wantErr: true},
		{name: "min burst zero", mutate: func(m *Mitigation) { m.MinBurst = 0 }, wantErr: true},
		{name: "refresh zero", mutate: func(m *Mitigation) { m.RefreshSeconds = 0 }, wantErr: true},
		{name: "staleness below refresh", mutate: func(m *Mitigation) { m.MaxStalenessSeconds = 1 }, wantErr: true},
		{name: "staleness equal to refresh is allowed", mutate: func(m *Mitigation) { m.MaxStalenessSeconds = 2 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := goodMitigation()
			if tt.mutate != nil {
				tt.mutate(m)
			}
			cfg := Config{
				ListenAddr: ":8080",
				Mitigation: m,
				Routes:     []Route{{Name: "orders", PathPrefix: "/orders", Upstream: "http://localhost:9001"}},
			}
			if !tt.noRateLimit {
				cfg.RateLimit = &RateLimit{RatePerSecond: 100, Burst: 100}
			}
			if err := cfg.Validate(); (err != nil) != tt.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestLoadMitigation(t *testing.T) {
	content := `{
  "listen_addr": ":8080",
  "rate_limit": {"rate_per_second": 100, "burst": 100},
  "mitigation": {"enabled": true, "redis_addr": "localhost:6379", "factor": 0.25,
                 "min_rate_per_second": 5, "min_burst": 5, "refresh_seconds": 2, "max_staleness_seconds": 10},
  "routes": [{"name": "orders", "path_prefix": "/orders", "upstream": "http://localhost:9001"}]
}`
	cfg, err := Load(writeConfig(t, content))
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	m := cfg.Mitigation
	if m == nil || !m.Enabled || m.RedisAddr != "localhost:6379" || m.Factor != 0.25 ||
		m.MinRatePerSecond != 5 || m.MinBurst != 5 || m.RefreshSeconds != 2 || m.MaxStalenessSeconds != 10 {
		t.Errorf("Mitigation = %+v, want the values from the file", m)
	}
}
