package main

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"
)

func TestServeFinishesInFlightRequest(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started) // tell the test the request is in flight
		<-release      // block until the test lets us finish
		w.WriteHeader(http.StatusOK)
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0") // port 0 = any free port
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: h}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	serveDone := make(chan error, 1)
	go func() { serveDone <- serve(ctx, srv, ln, 2*time.Second) }()

	type result struct {
		status int
		err    error
	}
	resCh := make(chan result, 1)
	go func() {
		client := &http.Client{Timeout: 5 * time.Second}
		resp, err := client.Get("http://" + ln.Addr().String())
		if err != nil {
			resCh <- result{err: err}
			return
		}
		resp.Body.Close()
		resCh <- result{status: resp.StatusCode}
	}()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("request never reached the handler")
	}

	cancel() // shutdown begins while the request is still running

	// serve must still be waiting for the request.
	select {
	case err := <-serveDone:
		t.Fatalf("serve returned before the request finished: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	close(release) // let the handler finish

	// TODO 1: receive from resCh (with a timeout), and fail if there was
	//         an error or the status is not 200.
	// TODO 2: receive from serveDone (with a timeout), and fail if serve
	//         returned an error.
}

func TestServeShutdownDeadline(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release // never finishes until the test cleans up
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: h}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	serveDone := make(chan error, 1)
	go func() { serveDone <- serve(ctx, srv, ln, 50*time.Millisecond) }()

	go func() {
		client := &http.Client{Timeout: 5 * time.Second}
		resp, err := client.Get("http://" + ln.Addr().String())
		if err == nil {
			resp.Body.Close()
		}
	}()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("request never reached the handler")
	}

	cancel()

	select {
	case err := <-serveDone:
		if err == nil {
			t.Error("serve returned nil, want a deadline error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("serve never returned")
	}

	close(release) // let the handler goroutine finish
	srv.Close()
}
