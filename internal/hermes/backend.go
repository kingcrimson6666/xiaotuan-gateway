package hermes

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/coder/websocket"
	"personal-agent/platform/internal/agent"
	"personal-agent/platform/internal/pipe"
	"personal-agent/platform/internal/routes"
	"personal-agent/platform/wire"
)

func loopback(port int) string { return "127.0.0.1:" + strconv.Itoa(port) }
func (b *Backend) request(ctx context.Context, s *session, method, path string, body []byte) (*http.Response, error) {
	native := strings.HasPrefix(path, "/api/")
	if native {
		u, err := url.Parse(path)
		if err != nil {
			return nil, unavailable
		}
		if u.Path == "/api/profiles/sessions" {
			q := u.Query()
			q.Set("profile", "default")
			u.RawQuery = q.Encode()
			path = u.RequestURI()
		}
	}
	purpose := ""
	if native {
		purpose = "native-http"
	}
	for attempt := 0; attempt < 2; attempt++ {
		d, ticket, err := s.grant(ctx, purpose)
		if err != nil {
			if native {
				var setup *admissionFailure
				if !errors.As(err, &setup) {
					err = &admissionFailure{"helper", err}
				}
			}
			return nil, err
		}
		port := d.Product
		if native {
			port = d.Gateway
		}
		req, err := http.NewRequestWithContext(ctx, method, "http://"+loopback(port)+path, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		if native {
			req.Header.Set("X-Hermes-Gateway-Ticket", ticket)
		} else {
			req.AddCookie(&http.Cookie{Name: "pa_session", Value: d.Cookie})
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := b.client.Do(req)
		if err != nil {
			return nil, err
		}
		// Only explicit pre-dispatch authentication failures may be retried here.
		if !native && resp.StatusCode == 401 && attempt == 0 {
			resp.Body.Close()
			purpose = "cookie"
			continue
		}
		return resp, nil
	}
	return nil, unavailable
}

// The caller already validated the route. Only the four read-only Hermes
// endpoints can acquire another single-use ticket after a temporary failure.
// A response from the relay (including a rejection) is always final.
func nativeRead(ctx context.Context, path string, fetch func() (*http.Response, error)) (*http.Response, error) {
	var prev string
	for attempt := 0; ; attempt++ {
		response, err := fetch()
		if err == nil {
			if prev != "" {
				readMetric(path, prev, "recovered", response.StatusCode)
			}
			return response, nil
		}
		stage := "transport"
		var setup *admissionFailure
		if errors.As(err, &setup) {
			stage = setup.stage
		}
		if attempt > 0 || ctx.Err() != nil || errors.Is(err, denied) || errors.Is(err, context.Canceled) ||
			errors.Is(err, context.DeadlineExceeded) {
			readMetric(path, stage, "stopped", 0)
			return nil, err
		}
		prev = stage
		readMetric(path, stage, "retry", 0)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(140 * time.Millisecond):
		}
	}
}

type admissionFailure struct {
	stage string
	err   error
}

func (e *admissionFailure) Error() string { return "local authorization unavailable" }
func (e *admissionFailure) Unwrap() error { return e.err }

func readMetric(path, stage, action string, status int) {
	if os.Getenv("PA_E7_READ_METRICS") != "1" {
		return
	}
	route, _, _ := strings.Cut(path, "?")
	switch route {
	case "/api/status", "/api/profiles", "/api/profiles/active", "/api/profiles/sessions":
		fmt.Fprintf(os.Stderr, "native_stage %s %s %s %d\n", route, stage, action, status)
	}
}

func (b *Backend) Call(ctx context.Context, f *wire.Frame) (int, []byte) {
	bad := []byte(`{"error":"product_unavailable"}`)
	s := b.sessions[f.Device]
	if s == nil || f.Method == "WS" || !routes.Allowed(f.Method, f.Path, f.Payload) {
		return 403, []byte(`{"error":"forbidden"}`)
	}
	if f.Path == routes.Describe {
		d, _, err := s.grant(ctx, "")
		if err != nil {
			return 503, bad
		}
		return 200, d.public()
	}
	fetch := func() (*http.Response, error) { return b.request(ctx, s, f.Method, f.Path, f.Payload) }
	var response *http.Response
	var err error
	native := f.Method == "GET" && strings.HasPrefix(f.Path, "/api/")
	if native {
		response, err = nativeRead(ctx, f.Path, fetch)
	} else {
		response, err = fetch()
	}
	if err != nil {
		if native && errors.Is(err, denied) {
			return 403, []byte(`{"error":"forbidden"}`)
		}
		return 502, bad
	}
	defer response.Body.Close()
	if native && (response.StatusCode == 401 || response.StatusCode == 403) {
		return 403, []byte(`{"error":"forbidden"}`)
	}
	if !strings.HasPrefix(response.Header.Get("Content-Type"), "application/json") {
		if native {
			readMetric(f.Path, "content-type", "stopped", response.StatusCode)
		}
		return 502, bad
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, pipe.MaxPayload+1))
	if err != nil || len(data) > pipe.MaxPayload || !json.Valid(data) {
		if native {
			readMetric(f.Path, "body", "stopped", response.StatusCode)
		}
		return 502, bad
	}
	return response.StatusCode, data
}
func (b *Backend) Open(ctx context.Context, f *wire.Frame) (agent.Channel, error) {
	s := b.sessions[f.Device]
	if s == nil || !routes.Allowed("WS", f.Path, nil) {
		return nil, unavailable
	}
	if f.Path == routes.Native {
		d, ticket, err := s.grant(ctx, "interactive")
		if err != nil {
			return nil, err
		}
		dial, stop := context.WithTimeout(ctx, 8*time.Second)
		defer stop()
		c, _, err := websocket.Dial(dial, "ws://"+loopback(d.Gateway)+routes.Native, &websocket.DialOptions{
			HTTPClient: b.client, Subprotocols: []string{"hermes-gateway-v1", "hermes-gateway-ticket." + ticket},
		})
		if err != nil {
			return nil, unavailable
		}
		if c.Subprotocol() != "hermes-gateway-v1" {
			c.CloseNow()
			return nil, unavailable
		}
		c.SetReadLimit(1 << 20)
		return &nativeSocket{c}, nil
	}
	u, _ := url.Parse(f.Path)
	after, _ := strconv.ParseUint(u.Query().Get("after"), 10, 64)
	events := &subscription{backend: b, s: s, after: after}
	if err := events.open(ctx); err != nil {
		return nil, err
	}
	return events, nil
}

type nativeSocket struct{ c *websocket.Conn }

func (n *nativeSocket) Read(ctx context.Context) ([]byte, error) {
	typ, p, e := n.c.Read(ctx)
	if e != nil || typ != websocket.MessageText {
		return nil, unavailable
	}
	return p, nil
}
func (n *nativeSocket) Write(ctx context.Context, p []byte) error {
	return n.c.Write(ctx, websocket.MessageText, p)
}
func (n *nativeSocket) Close() { _ = n.c.CloseNow() }

type subscription struct {
	backend *Backend
	s       *session
	after   uint64
	body    io.ReadCloser
	scanner *bufio.Scanner
}

func (e *subscription) open(ctx context.Context) error {
	path := routes.Events + "?after=" + strconv.FormatUint(e.after, 10)
	r, err := e.backend.request(ctx, e.s, "GET", path, nil)
	if err != nil {
		return err
	}
	if r.StatusCode != 200 || !strings.HasPrefix(r.Header.Get("Content-Type"), "text/event-stream") {
		r.Body.Close()
		return unavailable
	}
	e.body = r.Body
	e.scanner = bufio.NewScanner(e.body)
	e.scanner.Buffer(nil, pipe.MaxPayload)
	return nil
}
func (e *subscription) Read(ctx context.Context) ([]byte, error) {
	for {
		if !e.scanner.Scan() {
			e.body.Close()
			if e.scanner.Err() != nil || ctx.Err() != nil {
				return nil, unavailable
			}
			// The product intentionally ends SSE responses to revalidate the device.
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(200 * time.Millisecond):
			}
			if err := e.open(ctx); err != nil {
				return nil, err
			}
			continue
		}
		payload, ok := bytes.CutPrefix(e.scanner.Bytes(), []byte("data: "))
		if !ok {
			continue
		}
		var packet struct {
			Cursor *uint64 `json:"cursor"`
			Reset  bool    `json:"reset"`
		}
		if json.Unmarshal(payload, &packet) != nil || packet.Cursor == nil {
			return nil, unavailable
		}
		if !packet.Reset && *packet.Cursor <= e.after {
			continue
		}
		e.after = *packet.Cursor
		return bytes.Clone(payload), nil
	}
}
func (e *subscription) Write(context.Context, []byte) error { return unavailable }
func (e *subscription) Close() {
	if e.body != nil {
		e.body.Close()
	}
}
