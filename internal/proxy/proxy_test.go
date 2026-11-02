package proxy

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/config"
	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/middleware"
	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/router"
)

func newProxy(t *testing.T, upstreamURL string, timeout time.Duration) http.Handler {
	t.Helper()
	routes := []config.Route{{Name: "orders", PathPrefix: "/orders", Upstream: upstreamURL}}
	h, err := New(routes, Options{ResponseHeaderTimeout: timeout})
	if err != nil {
		t.Fatalf("New() error: %v", err)
	}
	return middleware.ResolveRoute(router.New(routes))(h)
}

type seen struct {
	method,
	path,
	query,
	header,
	body string // This "string" at the end applies to ALL fields above it!
}

func TestForwardRequest(t *testing.T) {

	got := make(chan seen, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 1. Request ki body (jo data bheja gaya hai) ko read karna
		b, _ := io.ReadAll(r.Body)
		// 2. Jo bhi data mila, use ek packet (seen struct) mein dalkar channel mein bhej dena
		got <- seen{r.Method, r.URL.Path, r.URL.RawQuery, r.Header.Get("X-Test"), string(b)}
		//response
		w.Header().Set("X-Upstream", "yes")
		w.WriteHeader(http.StatusCreated)
		io.WriteString(w, "created")

	}))

	defer upstream.Close()

	h := newProxy(t, upstream.URL, time.Second)
	//creating a req
	req := httptest.NewRequest(http.MethodPost, "/orders/42?x=1", strings.NewReader("hello"))
	req.Header.Set("X-Test", "abc")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusCreated)
	}
	if rec.Body.String() != "created" {
		t.Errorf("body = %q, want %q", rec.Body.String(), "created")
	}
	if rec.Header().Get("X-Upstream") != "yes" {
		t.Errorf("response header X-Upstream = %q, want %q", rec.Header().Get("X-Upstream"), "yes")
	}

	select {
	case s := <-got:
		want := seen{http.MethodPost, "/orders/42", "x=1", "abc", "hello"}

		if s != want {
			t.Errorf("upstream saw %+v, want %+v", s, want)
		}
	case <-time.After(time.Second):
		t.Fatal("upstream was never called")
	}

}

func TestNoMatch(t *testing.T) {
	h := newProxy(t, "http://127.0.0.1:1", time.Second)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/unknown", nil))
	if rec.Code != http.StatusNotFound {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusNotFound)
	}
}

func TestUpstreamRefused(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	url := upstream.URL
	upstream.Close() // nothing listens on this address any more

	h := newProxy(t, url, time.Second)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/orders/1", nil))
	if rec.Code != http.StatusBadGateway {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusBadGateway)
	}
}

func TestUpstreamTimeout(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
	}))
	defer upstream.Close()

	h := newProxy(t, upstream.URL, 50*time.Millisecond)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/orders/1", nil))
	if rec.Code != http.StatusGatewayTimeout {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusGatewayTimeout)
	}
}
