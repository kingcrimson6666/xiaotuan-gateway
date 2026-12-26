package relay

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/time/rate"
	"personal-agent/platform/internal/access"
)

func TestIngressRateAndRecovery(t *testing.T) {
	if ingressRate(2, 0) != 2048 || ingressRate(2, 3072) != 1536 || ingressRate(2, 1e8) != 384 {
		t.Fatal("budget across idle, busy and saturated traffic")
	}
	s := New(nil, access.Verifier{})
	l := s.PublicIngress(nil).(*ingress)
	defer l.stop()
	l.cores = 2
	l.limit = rate.NewLimiter(ingressRate(2, 0), 4)
	now := l.at
	s.Stats.Writes.Store(9000)
	l.reserve(now.Add(time.Millisecond * 240))
	if l.limit.Limit() != ingressRate(2, 0) {
		t.Fatal("sampled too early")
	}
	l.reserve(now.Add(time.Millisecond * 250))
	if l.stats.IngressPerSec.Load() != 384 || l.limit.Limit() != 384 {
		t.Fatal("busy period not reflected")
	}
	l.reserve(now.Add(time.Millisecond * 600))
	if l.stats.IngressPerSec.Load() != 2048 || l.limit.Limit() != 2048 {
		t.Fatal("budget did not recover")
	}
}

type testIngressListener struct {
	accepted chan struct{}
	pending  net.Conn
	once     sync.Once
}

func (l *testIngressListener) Accept() (net.Conn, error) {
	l.once.Do(func() { close(l.accepted) })
	return l.pending, nil
}
func (l *testIngressListener) Close() error   { return nil }
func (l *testIngressListener) Addr() net.Addr { return &net.TCPAddr{} }
func TestIngressInterruptsTLSWait(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	s := New(nil, access.Verifier{})
	inner := &testIngressListener{accepted: make(chan struct{}), pending: a}
	l := s.PublicIngress(inner).(*ingress)
	l.limit = rate.NewLimiter(.01, 1)
	l.at = time.Now().Add(time.Minute)
	if !l.limit.Allow() {
		t.Fatal("missing initial token")
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := l.Accept(); done <- err }()
	select {
	case <-inner.accepted:
	case <-ctx.Done():
		t.Fatal("no accept")
	}
	for s.Stats.IngressPaced.Load() == 0 && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	if s.Stats.IngressPaced.Load() != 1 {
		t.Fatal("did not pace")
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("waiter held shutdown")
	}
	if err := b.SetReadDeadline(time.Now().Add(time.Second)); err != nil && !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
	if _, err := b.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatal("peer was not closed", err)
	}
	r := httptest.NewRecorder()
	s.Metrics(r, httptest.NewRequest("GET", "/metrics", nil))
	for _, want := range []string{"ag_https_limit_per_second ", "ag_https_paced_total 1\n", "ag_https_delay_ns_total "} {
		if !strings.Contains(r.Body.String(), want) {
			t.Fatal("missing counter", want)
		}
	}
}

func TestPublicIngressIdleAccept(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := New(nil, access.Verifier{})
	gated := s.PublicIngress(ln)
	defer gated.Close()
	c, err := net.DialTimeout("tcp4", ln.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	a, err := gated.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if a.RemoteAddr().String() != c.LocalAddr().String() || s.Stats.IngressPaced.Load() != 0 {
		t.Fatal("idle connection changed")
	}
	if err := gated.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := gated.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatal("unexpected result from closed listener", err)
	}
}
