package config

import "testing"

func TestValidate(t *testing.T) {
	tests := []struct {
		name    string
		cfg     Config
		wantErr bool
	}{
		{
			name: "valid config",
			cfg: Config{
				ListenAddr: ":8080",
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: "http://localhost:9001"},
				},
			},
			wantErr: false,
		},
		{
			name: "empty listen address",
			cfg: Config{
				ListenAddr: "",
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: "http://localhost:9001"},
				},
			},
			wantErr: true,
		},
		{
			name: "no routes",
			cfg: Config{
				ListenAddr: ":8080",
				Routes:     nil,
			},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.cfg.Validate()
			if (err != nil) != tt.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}
