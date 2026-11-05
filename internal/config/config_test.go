package config

import (
	"testing"
)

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
			wantErr: false, //yh value pass honi chyie config func mein koi eroror nhi chyie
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
		{
			name: "prefix without leading slash",
			cfg: Config{
				ListenAddr: ":8080",
				Routes: []Route{
					{Name: "orders", PathPrefix: "orders", Upstream: "http://localhost:9001"},
				},
			},
			wantErr: true,
		},
		{
			name: "upstream without scheme",
			cfg: Config{
				ListenAddr: ":8080",
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: "localhost:9000"},
				},
			},
			wantErr: true,
		},
		{
			name: "upstream without host",
			cfg: Config{
				ListenAddr: ":8080",
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: "http://"},
				},
			},
			wantErr: true,
		},
		{
			name: "upstream bare hostname",
			cfg: Config{
				ListenAddr: ":8080",
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: "localhost"},
				},
			},
			wantErr: true,
		},
		{
			name: "upstream with wrong scheme",
			cfg: Config{
				ListenAddr: ":8080",
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: "ftp://localhost:9000"},
				},
			},
			wantErr: true,
		},
		{
			name: "empty upstream",
			cfg: Config{
				ListenAddr: ":8080",
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: ""},
				},
			},
			wantErr: true,
		},
		{
			name: "valid https upstream",
			cfg: Config{
				ListenAddr: ":8080",
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: "https://example.com"},
				},
			},
			wantErr: false,
		},
		{
			name: "duplicate route name",
			cfg: Config{
				ListenAddr: ":8080",
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: "http://localhost:9001"},
					{Name: "orders", PathPrefix: "/orders-archive", Upstream: "http://localhost:9002"},
				},
			},
			wantErr: true,
		},
		{
			name: "duplicate path prefix",
			cfg: Config{
				ListenAddr: ":8080",
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: "http://localhost:9001"},
					{Name: "archive", PathPrefix: "/orders", Upstream: "http://localhost:9002"},
				},
			},
			wantErr: true,
		},
		{
			name: "multiple valid routes",
			cfg: Config{
				ListenAddr: ":8080",
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: "http://localhost:9001"},
					{Name: "users", PathPrefix: "/users", Upstream: "http://localhost:9002"},
				},
			},
			wantErr: false,
		},
		{
			name: "valid rate limit",
			cfg: Config{
				ListenAddr: ":8080",
				RateLimit:  &RateLimit{RatePerSecond: 5, Burst: 10},
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: "http://localhost:9001"},
				},
			},
			wantErr: false,
		},
		{
			name: "rate limit with zero rate",
			cfg: Config{
				ListenAddr: ":8080",
				RateLimit:  &RateLimit{RatePerSecond: 0, Burst: 10},
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: "http://localhost:9001"},
				},
			},
			wantErr: true,
		},
		{
			name: "rate limit with zero burst",
			cfg: Config{
				ListenAddr: ":8080",
				RateLimit:  &RateLimit{RatePerSecond: 5, Burst: 0},
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: "http://localhost:9001"},
				},
			},
			wantErr: true,
		},
		{
			name: "valid circuit breaker",
			cfg: Config{
				ListenAddr:     ":8080",
				CircuitBreaker: &CircuitBreaker{FailureThreshold: 5, OpenSeconds: 10, MaxProbes: 2},
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: "http://localhost:9001"},
				},
			},
			wantErr: false,
		},
		{
			name: "circuit breaker with zero threshold",
			cfg: Config{
				ListenAddr:     ":8080",
				CircuitBreaker: &CircuitBreaker{FailureThreshold: 0, OpenSeconds: 10, MaxProbes: 2},
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: "http://localhost:9001"},
				},
			},
			wantErr: true,
		},
		{
			name: "circuit breaker with zero open seconds",
			cfg: Config{
				ListenAddr:     ":8080",
				CircuitBreaker: &CircuitBreaker{FailureThreshold: 5, OpenSeconds: 0, MaxProbes: 2},
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: "http://localhost:9001"},
				},
			},
			wantErr: true,
		},
		{
			name: "circuit breaker with zero probes",
			cfg: Config{
				ListenAddr:     ":8080",
				CircuitBreaker: &CircuitBreaker{FailureThreshold: 5, OpenSeconds: 10, MaxProbes: 0},
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: "http://localhost:9001"},
				},
			},
			wantErr: true,
		},
		{
			name: "valid events",
			cfg: Config{
				ListenAddr: ":8080",
				Events:     &Events{Brokers: []string{"localhost:19092"}, Topic: "gateway.requests", SampleRate: 1},
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: "http://localhost:9001"},
				},
			},
			wantErr: false,
		},
		{
			name: "events without brokers",
			cfg: Config{
				ListenAddr: ":8080",
				Events:     &Events{Topic: "gateway.requests", SampleRate: 1},
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: "http://localhost:9001"},
				},
			},
			wantErr: true,
		},
		{
			name: "events with an empty broker address",
			cfg: Config{
				ListenAddr: ":8080",
				Events:     &Events{Brokers: []string{""}, Topic: "gateway.requests", SampleRate: 1},
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: "http://localhost:9001"},
				},
			},
			wantErr: true,
		},
		{
			name: "events without topic",
			cfg: Config{
				ListenAddr: ":8080",
				Events:     &Events{Brokers: []string{"localhost:19092"}, SampleRate: 1},
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: "http://localhost:9001"},
				},
			},
			wantErr: true,
		},
		{
			name: "events with sample rate zero",
			cfg: Config{
				ListenAddr: ":8080",
				Events:     &Events{Brokers: []string{"localhost:19092"}, Topic: "gateway.requests", SampleRate: 0},
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: "http://localhost:9001"},
				},
			},
			wantErr: true,
		},
		{
			name: "events with sample rate above one",
			cfg: Config{
				ListenAddr: ":8080",
				Events:     &Events{Brokers: []string{"localhost:19092"}, Topic: "gateway.requests", SampleRate: 1.5},
				Routes: []Route{
					{Name: "orders", PathPrefix: "/orders", Upstream: "http://localhost:9001"},
				},
			},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.cfg.Validate() //since validate is maethod  of config by default it get arguments no need to pass argument
			if (err != nil) != tt.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

// func TestIsPositive(t*testing.T){
//     test :=[]struct{
// 		name string
// 		n int
// 		want bool

//     }{
// 		{name:"psoitive",n:5,want:true},
// 		{ name: "zero",n:0,want:true},
// 		{name:"negative",n:-5,want:false},

// 	},

// 	for _,tt := range test{
// 		t.Run(tt.name func(t*testing.t){
// 			got:= isPositve(n)
// 			if(got!=tt.want){
// 				t.Errorf( show tt.n, got and tt.want  )
// 			}
// 		})
// 	}
// }
