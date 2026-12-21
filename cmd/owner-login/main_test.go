package main

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestLoginRoute(t *testing.T) {
	calls := 0
	g := gate{byIP: map[string]quota{}, active: make(chan struct{}, 1), auth: func(_ context.Context, b []byte) (int, []byte) {
		calls++
		return 401, b
	}}
	invoke := func(method, path, body string, code int) {
		r := httptest.NewRequest(method, "https://example.org"+path, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("X-Forwarded-For", time.Now().String())
		r.RequestURI = path
		w := httptest.NewRecorder()
		g.ServeHTTP(w, r)
		if w.Code != code || w.Body.Len() != 0 || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("got %d for %s", w.Code, path)
		}
	}
	const p = "/v1/owner/login"
	for _, path := range []string{"/", "/v1/owner/bind", "/v1/device/token", "/v1/security/status", p + "?x=1"} {
		invoke("POST", path, "{}", 404)
	}
	invoke("GET", p, "{}", 404)
	invoke("POST", p, strings.Repeat("1", maxBody+1), 404)
	for i := 0; i < 6; i++ {
		invoke("POST", p, "{}", 401)
	}
	invoke("POST", p, "{}", 429)
	if calls != 6 {
		t.Fatal(calls)
	}
}
func TestGlobalLimit(t *testing.T) {
	g := gate{byIP: map[string]quota{}}
	now := time.Now()
	for i := 0; i < 18; i++ {
		if !g.allow(string(rune(i)), now) {
			t.Fatal("early limit")
		}
	}
	if g.allow("other", now) || !g.allow("other", now.Add(time.Minute)) {
		t.Fatal("window")
	}
}
