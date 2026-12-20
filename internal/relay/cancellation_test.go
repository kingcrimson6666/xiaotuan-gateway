package relay_test

import (
	"context"
	"crypto/tls"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"personal-agent/platform/internal/agent"
	"personal-agent/platform/wire"
)

type slowProduct struct {
	agent.Echo
	admitted  chan struct{}
	cancelled chan struct{}
}

func (b *slowProduct) Call(ctx context.Context, f *wire.Frame) (int, []byte) {
	close(b.admitted)
	<-ctx.Done()
	close(b.cancelled)
	return 503, []byte(`{"error":"closed"}`)
}

func TestClosingClientIsDistinctFromLostConnector(t *testing.T) {
	e := start(t)
	backend := &slowProduct{admitted: make(chan struct{}), cancelled: make(chan struct{})}
	e.attach(t, "one", backend)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r, _ := http.NewRequestWithContext(ctx, "GET", e.http.URL+"/v1/assistant", nil)
	r.Header.Set("Authorization", "Bearer "+e.token(t, "one", "desk"))
	ended := make(chan error, 1)
	go func() {
		res, err := e.tlsClient.Do(r)
		if res != nil {
			res.Body.Close()
		}
		ended <- err
	}()
	select {
	case <-backend.admitted:
	case <-time.After(3 * time.Second):
		t.Fatal("no submission")
	}
	cancel()
	if err := <-ended; !errors.Is(err, context.Canceled) {
		t.Fatal("cancel", err)
	}
	select {
	case <-backend.cancelled:
	case <-time.After(4 * time.Second):
		t.Fatal("no cancellation")
	}
	waitFor(t, func() bool {
		return e.service.Stats.Cancelled.Load() == 1 && e.service.Registry.Get("one").Active() == 0
	})
	if e.service.Stats.Drops.Load() != 0 || e.service.Stats.Rejected.Load() != 0 {
		t.Fatal("miscounted cancellation")
	}
	w := httptest.NewRecorder()
	e.service.Metrics(w, httptest.NewRequest("GET", "/metrics", nil))
	metrics := w.Body.String()
	for _, s := range []string{"Bearer ", "/v1/assistant", "pc-one", "desk", "Authorization"} {
		if strings.Contains(metrics, s) {
			t.Fatal("private label", s)
		}
	}
}
func TestAnonymousAdmissionAndIdentityAmbiguity(t *testing.T) {
	e := start(t)
	handler := e.service.Handler()
	req := func() *http.Request {
		r := httptest.NewRequest("GET", "/v1/gateway/me", nil)
		r.TLS = &tls.ConnectionState{}
		return r
	}
	raw := e.token(t, "one", "desk")
	for _, h := range []string{"Authorization", "Origin", "X-Pa-Handoff"} {
		r := req()
		r.Header.Set("Authorization", "Bearer "+raw)
		r.Header.Set("Origin", "https://"+r.Host)
		r.Header.Add(h, "ambiguous")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != 403 {
			t.Fatal(h, w.Code)
		}
	}
	limited := false
	for range 1000 {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req())
		if w.Code == 429 {
			limited = true
			break
		}
		if w.Code != 401 {
			t.Fatal("unexpected", w.Code)
		}
	}
	if !limited {
		t.Fatal("no anonymous admission bound")
	}
}
