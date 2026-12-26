package relay_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"

	"personal-agent/platform/internal/agent"
	"personal-agent/platform/wire"
)

type unhealthyProduct struct {
	agent.Echo
	count atomic.Int32
	open  atomic.Int32
	code  atomic.Int32
}

func (b *unhealthyProduct) Call(ctx context.Context, f *wire.Frame) (int, []byte) {
	b.count.Add(1)
	return int(b.code.Load()), []byte(`{"ok":false}`)
}
func (b *unhealthyProduct) Open(context.Context, *wire.Frame) (agent.Channel, error) {
	b.open.Add(1)
	return nil, errors.New("temporarily unavailable")
}

func TestCircuitHTTPIsolationAndFreshRegistration(t *testing.T) {
	e := start(t)
	b := new(unhealthyProduct)
	_, cancel := e.attach(t, "one", b)
	e.attach(t, "two", agent.Echo{Account: "two"})
	token := e.token(t, "one", "desk")
	const path = "/v1/requests"
	b.code.Store(429)
	for range 6 {
		e.call(t, token, "POST", path, "{}", 429)
	}
	b.code.Store(503)
	for range 4 {
		e.call(t, token, "POST", path, "{}", 503)
	}
	req, _ := http.NewRequest("GET", e.http.URL+"/v1/assistant", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := e.tlsClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 503 || res.Header.Get("Retry-After") == "" {
		t.Fatal("expected retry hint")
	}
	if body := e.call(t, token, "POST", path, "{}", 503); !bytes.Contains(body, []byte("upstream_circuit_open")) {
		t.Fatal("not short-circuited")
	}
	if b.count.Load() != 10 || e.service.Stats.CircuitOpens.Load() != 1 || e.service.Stats.CircuitRejected.Load() != 2 {
		t.Fatal("replay or missed trip", b.count.Load())
	}
	e.call(t, e.token(t, "two", "desk"), "GET", "/v1/assistant", "", 200)
	e.call(t, token, "GET", "/v1/gateway/me", "", 200)
	b.code.Store(200)
	e.call(t, token, "POST", "/v1/security/controls", "{}", 200)
	cancel()
	waitFor(t, func() bool { return e.service.Registry.Get("one") == nil })
	e.attach(t, "one", agent.Echo{Account: "one"})
	e.call(t, token, "GET", "/v1/assistant", "", 200)
}

func TestCircuitSocketFailureDoesNotBlockHTTP(t *testing.T) {
	e := start(t)
	b := new(unhealthyProduct)
	b.code.Store(200)
	e.attach(t, "one", b)
	token := e.token(t, "one", "desk")
	for range 6 {
		if c, err := e.dial(t, token, "/api/ws", "hermes-gateway-v1"); err == nil {
			c.CloseNow()
			t.Fatal("unexpected open")
		}
	}
	if b.open.Load() != 4 || e.service.Stats.CircuitRejected.Load() != 2 {
		t.Fatal("unbounded opens", b.open.Load())
	}
	e.call(t, token, "GET", "/v1/assistant", "", 200)
}
