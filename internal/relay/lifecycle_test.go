package relay_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"personal-agent/platform/internal/agent"
	"personal-agent/platform/wire"
)

func TestEmergencyRevocationHasItsOwnCapacity(t *testing.T) {
	e := start(t)
	e.attach(t, "one", agent.Echo{})
	user := e.token(t, "one", "desk")
	target := e.token(t, "one", "phone")
	sock, err := e.dial(t, target, "/api/ws", "hermes-gateway-v1")
	if err != nil {
		t.Fatal(err)
	}
	defer sock.CloseNow()
	for range cap(e.service.Slots) {
		e.service.Slots <- struct{}{}
	}
	e.call(t, user, "GET", "/v1/assistant", "", 429)
	e.call(t, user, "POST", "/v1/gateway/revoke", `{"device":"phone"}`, 200)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if _, _, err = sock.Read(ctx); err == nil || ctx.Err() != nil {
		t.Fatal("live device did not stop")
	}
	for range cap(e.service.Slots) {
		<-e.service.Slots
	}
	e.call(t, target, "GET", "/v1/assistant", "", 403)
	e.call(t, user, "GET", "/v1/assistant", "", 200)
}

type pendingCall struct {
	agent.Echo
	entered chan struct{}
	finish  chan struct{}
	calls   atomic.Int32
}

func (p *pendingCall) Call(ctx context.Context, f *wire.Frame) (int, []byte) {
	p.calls.Add(1)
	select {
	case p.entered <- struct{}{}:
	default:
	}
	select {
	case <-p.finish:
		return 200, f.Payload
	case <-ctx.Done():
		return 503, []byte("{}")
	}
}

func TestBeginDrainCompletesExistingCallAndRejectsNewWork(t *testing.T) {
	e := start(t)
	p := &pendingCall{entered: make(chan struct{}, 1), finish: make(chan struct{})}
	e.attach(t, "one", p)
	token := e.token(t, "one", "desk")
	sock, err := e.dial(t, token, "/api/ws", "hermes-gateway-v1")
	if err != nil {
		t.Fatal(err)
	}
	defer sock.CloseNow()
	ready := func() int {
		w := httptest.NewRecorder()
		e.service.Ready(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		return w.Code
	}
	if ready() != 200 {
		t.Fatal("not ready before draining")
	}
	reply := make(chan []byte, 1)
	go func() { reply <- e.call(t, token, "POST", "/v1/requests", `{"value":1}`, 200) }()
	select {
	case <-p.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("not dispatched")
	}
	e.service.BeginDrain()
	e.service.BeginDrain()
	if ready() != 503 {
		t.Fatal("still ready")
	}
	e.call(t, token, "GET", "/healthz", "", 200)
	e.call(t, token, "POST", "/v1/requests", "{}", 503)
	if c, err := e.dial(t, token, "/api/ws", "hermes-gateway-v1"); err == nil {
		c.CloseNow()
		t.Fatal("new socket during drain")
	}
	close(p.finish)
	if string(<-reply) != `{"value":1}` || p.calls.Load() != 1 {
		t.Fatal("lost or replayed request")
	}
	e.service.CloseStreams()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if _, _, err = sock.Read(ctx); err == nil || ctx.Err() != nil {
		t.Fatal("upgrade not closed")
	}
	waitFor(t, func() bool { return len(e.service.Streams) == 0 && len(e.service.Slots) == 0 })
}
