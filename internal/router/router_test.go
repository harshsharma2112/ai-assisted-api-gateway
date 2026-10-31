package router

import (
	"testing"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/config"
)

func TestMatch(t *testing.T) {
	routes := []config.Route{
		{Name: "orders", PathPrefix: "/orders", Upstream: "http://localhost:9001"},
		{Name: "orders-v2", PathPrefix: "/orders/v2", Upstream: "http://localhost:9003"},
		{Name: "users", PathPrefix: "/users", Upstream: "http://localhost:9002"},
	}
	r := New(routes)

	tests := []struct {
		name     string
		path     string
		wantName string
		wantOK   bool
	}{
		{name: "exact match", path: "/orders", wantName: "orders", wantOK: true},
		{name: "sub path", path: "/orders/42", wantName: "orders", wantOK: true},
		{name: "trailing slash", path: "/orders/", wantName: "orders", wantOK: true},
		{name: "longest prefix wins", path: "/orders/v2/items", wantName: "orders-v2", wantOK: true},
		{name: "other route", path: "/users/7", wantName: "users", wantOK: true},
		{name: "boundary: orders-archive is not orders", path: "/orders-archive", wantOK: false},
		{name: "no match", path: "/unknown", wantOK: false},
		{name: "root path", path: "/", wantOK: false},
		{name: "empty path", path: "", wantOK: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := r.Match(tt.path)
			if ok != tt.wantOK {
				t.Fatalf("Match(%q) ok = %v, want %v", tt.path, ok, tt.wantOK)
			}
			if ok && got.Name != tt.wantName {
				t.Errorf("Match(%q) route = %q, want %q", tt.path, got.Name, tt.wantName)
			}
		})
	}
}
