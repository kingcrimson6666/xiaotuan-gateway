package relay_test

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"personal-agent/platform/internal/agent"
	"personal-agent/platform/wire"
)

// Produce finite data only inside httptest. A client that stops reading
// must not evict a second device sharing its Connector or poison a redial.
type twoReaders struct {
	agent.Echo
	slow *backlog
	once atomic.Bool
}
type backlog struct {
	start  chan struct{}
	closed chan struct{}
	n      int
	block  []byte
}

func (b *twoReaders) Open(ctx context.Context, f *wire.Frame) (agent.Channel, error) {
	if f.Device == "desk" && b.once.CompareAndSwap(false, true) {
		return b.slow, nil
	}
	return b.Echo.Open(ctx, f)
}
func (b *backlog) Read(ctx context.Context) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-b.start:
	}
	if b.n >= 128 {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(7 * time.Millisecond):
		b.n++
		return b.block, nil
	}
}
func (*backlog) Write(context.Context, []byte) error { return nil }
func (b *backlog) Close()                            { close(b.closed) }

func TestSlowWSSReaderIsolatedAndCanRejoin(t *testing.T) {
	e := start(t)
	b := &twoReaders{Echo: agent.Echo{Account: "one"}, slow: &backlog{
		start: make(chan struct{}), closed: make(chan struct{}), block: bytes.Repeat([]byte("x"), 128<<10)}}
	c, _ := e.attach(t, "one", b)
	token := e.token(t, "one", "desk")
	const path = "/api/ws"
	const protocol = "hermes-gateway-v1"
	tr := e.tlsClient.Transport.(*http.Transport).Clone()
	defer tr.CloseIdleConnections()
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		var dialer net.Dialer
		conn, err := dialer.DialContext(ctx, network, addr)
		if err == nil {
			if tcp, ok := conn.(*net.TCPConn); ok {
				if err := tcp.SetReadBuffer(16 << 10); err != nil {
					conn.Close()
					return nil, err
				}
			}
		}
		return conn, err
	}
	slow, _, err := websocket.Dial(t.Context(), "wss"+strings.TrimPrefix(e.http.URL, "https")+path,
		&websocket.DialOptions{HTTPClient: &http.Client{Transport: tr, Timeout: 5 * time.Second},
			HTTPHeader: http.Header{"Authorization": {"Bearer " + token}}, Subprotocols: []string{protocol}})
	if err != nil {
		t.Fatal(err)
	}
	defer slow.CloseNow()
	fast, err := e.dial(t, e.token(t, "one", "phone"), path, protocol)
	if err != nil {
		t.Fatal(err)
	}
	defer fast.CloseNow()
	waitFor(t, func() bool { return e.service.Stats.Devices.Load() == 2 })
	round := func(ws *websocket.Conn, i byte) {
		t.Helper()
		data := []byte{'o', 'k', i}
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		if err := ws.Write(ctx, websocket.MessageText, data); err != nil {
			t.Fatal(err)
		}
		typ, got, err := ws.Read(ctx)
		if typ != websocket.MessageText || err != nil || !bytes.Equal(got, data) {
			t.Fatalf("fast device failed at %d: %v", i, err)
		}
	}
	close(b.slow.start)
	timed := time.After(8 * time.Second)
	count := 0
probe:
	for {
		round(fast, byte('A'+count%26))
		count++
		select {
		case <-timed:
			t.Fatal("slow lane did not terminate")
		case <-b.slow.closed:
			break probe
		case <-time.After(22 * time.Millisecond):
		}
	}
	_, peak, rejected := e.service.Budget.Snapshot()
	if rejected == 0 || peak > 16<<20 || count < 2 {
		t.Fatalf("backpressure not observed: rejections=%d peak=%d fast=%d", rejected, peak, count)
	}
	t.Logf("slow stream cancelled, bytes high-water %d, queue rejections %d, fast echoes %d", peak, rejected, count)
	slow.CloseNow()
	round(fast, 'x')
	retry, err := e.dial(t, token, path, protocol)
	if err != nil {
		t.Fatal(err)
	}
	defer retry.CloseNow()
	round(retry, 'y')
	fast.CloseNow()
	retry.CloseNow()
	waitFor(t, func() bool {
		used, _, _ := e.service.Budget.Snapshot()
		return e.service.Stats.Devices.Load() == 0 && e.service.Registry.Get("one") != nil && e.service.Registry.Get("one").Active() == 0 && used == 0
	})
	if c.Sessions.Load() != 1 {
		t.Fatal("slow device forced the entire computer to reconnect")
	}
}
