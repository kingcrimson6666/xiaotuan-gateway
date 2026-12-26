package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestShutdownDrainsPublicAndPeerTogether(t *testing.T) {
	started := make(chan struct{}, 2)
	stopping := make(chan struct{}, 2)
	release := make(chan struct{})
	done := make(chan bool, 2)
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	serve := func() *http.Server {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			started <- struct{}{}
			select {
			case <-release:
				_, _ = w.Write([]byte("ok"))
			case <-r.Context().Done():
			}
		}))
		t.Cleanup(s.Close)
		s.Config.RegisterOnShutdown(func() { stopping <- struct{}{} })
		go func() {
			r, _ := http.NewRequestWithContext(ctx, "GET", s.URL, nil)
			resp, err := s.Client().Do(r)
			if err != nil {
				done <- false
				return
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			done <- err == nil && string(body) == "ok"
		}()
		return s.Config
	}
	h, p := serve(), serve()
	wait := func(ch chan struct{}) {
		for range 2 {
			select {
			case <-ch:
			case <-ctx.Done():
				t.Fatal("not concurrent")
			}
		}
	}
	wait(started)
	ended := make(chan error, 1)
	go func() { ended <- shutdownHTTP(ctx, h, nil, p) }()
	wait(stopping)
	close(release)
	if err := <-ended; err != nil {
		t.Fatal(err)
	}
	if !<-done || !<-done {
		t.Fatal("lost response")
	}
}

func TestShutdownDeadlineInterruptsStuckCall(t *testing.T) {
	started := make(chan struct{})
	stopped := make(chan struct{})
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
		close(stopped)
	}))
	defer s.Close()
	ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	go func() {
		req, _ := http.NewRequestWithContext(ctx, "GET", s.URL, nil)
		res, _ := s.Client().Do(req)
		if res != nil {
			res.Body.Close()
		}
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("never started")
	}
	deadline, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer cancel()
	if err := shutdownHTTP(deadline, s.Config); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("not interrupted")
	}
}
