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
