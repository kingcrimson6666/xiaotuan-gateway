package relay_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"personal-agent/platform/internal/access"
	"personal-agent/platform/internal/agent"
	"personal-agent/platform/internal/lab"
	"personal-agent/platform/internal/relay"
	"personal-agent/platform/wire"
)

type environment struct {
	service          *relay.Service
	clients, servers *lab.Authority
	tlsClient        *http.Client
	http             *httptest.Server
	addr             string
	key              ed25519.PrivateKey
}

func start(t *testing.T) *environment {
	t.Helper()
	e := &environment{clients: lab.NewCA("computers"), servers: lab.NewCA("public")}
	dir, err := access.NewFixed([]access.Fixture{
		{Binding: access.Binding{Account: "one", Instance: "pc-one", Generation: 1}, Devices: []string{"desk", "phone"}},
		{Binding: access.Binding{Account: "two", Instance: "pc-two", Generation: 2}, Devices: []string{"desk"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	pub, key, _ := ed25519.GenerateKey(rand.Reader)
	e.key = key
	e.service = relay.New(dir, access.Verifier{Issuer: "lab", Audience: "platform", Key: pub})
	e.service.Interval = 350 * time.Millisecond
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	e.addr = ln.Addr().String()
	certs := e.servers.Issue("").TLS()
	g := e.service.GRPC(&tls.Config{MinVersion: tls.VersionTLS13, Certificates: certs, ClientCAs: e.clients.Pool(), ClientAuth: tls.RequireAndVerifyClientCert})
	go g.Serve(ln)
	t.Cleanup(g.Stop)
	e.http = httptest.NewUnstartedServer(e.service.Handler())
	e.http.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: certs}
	e.http.StartTLS()
	t.Cleanup(e.http.Close)
	e.tlsClient = &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: e.servers.Pool()}}, Timeout: 5 * time.Second}
	t.Cleanup(e.tlsClient.CloseIdleConnections)
	return e
}
func waitFor(t *testing.T, f func() bool) {
	t.Helper()
	until := time.Now().Add(12 * time.Second)
	for !f() {
		if time.Now().After(until) {
			t.Fatal("state transition timed out")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
func (e *environment) token(t *testing.T, a, d string) string {
	t.Helper()
	// A fixture already in its validity window stays valid across a small
	// wall-clock correction in a VM. Never grant leeway to real tokens.
	now := time.Now()
	raw, err := e.service.Verifier.SignAt(e.key, access.Person{Account: a, Device: d, Epoch: 1, Expires: now.Add(2 * time.Minute)}, lab.FixtureIssuedAt(now))
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
func (e *environment) attach(t *testing.T, account string, backend agent.Backend) (*agent.Connector, context.CancelFunc) {
	t.Helper()
	x := "pc-" + account
	c := &agent.Connector{Address: e.addr, Instance: x, Account: account, TLS: &tls.Config{RootCAs: e.servers.Pool(), Certificates: e.clients.Issue(x).TLS()}, Backend: backend}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	go c.Run(ctx)
	waitFor(t, c.Ready.Load)
	return c, cancel
}
func (e *environment) call(t *testing.T, token, method, path, stringBody string, expect int) []byte {
	t.Helper()
	r, _ := http.NewRequest(method, e.http.URL+path, strings.NewReader(stringBody))
	r.Header.Set("Authorization", "Bearer "+token)
	resp, err := e.tlsClient.Do(r)
	if err != nil {
		t.Error(err)
		return nil
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != expect {
		t.Errorf("%s %d want %d %s", path, resp.StatusCode, expect, body)
		return nil
	}
	return body
}
func (e *environment) dial(t *testing.T, token, path, proto string) (*websocket.Conn, error) {
	h := http.Header{}
	if token != "" {
		h.Set("Authorization", "Bearer "+token)
	}
	c, _, err := websocket.Dial(t.Context(), "wss"+strings.TrimPrefix(e.http.URL, "https")+path, &websocket.DialOptions{HTTPClient: e.tlsClient, HTTPHeader: h, Subprotocols: strings.Split(proto, ",")})
	return c, err
}
func TestHTTPSDeviceBindingAndRestart(t *testing.T) {
	e := start(t)
	token := e.token(t, "one", "desk")
	e.call(t, token, "GET", "/v1/assistant", "", 503)
	c, cancel := e.attach(t, "one", agent.Echo{Account: "one"})
	e.attach(t, "two", agent.Echo{Account: "two"})
	a2 := e.token(t, "two", "desk")
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Go(func() {
			a, raw := "one", token
			if i%2 == 0 {
				a, raw = "two", a2
			}
			b := e.call(t, raw, "GET", "/v1/assistant", "", 200)
			if !bytes.Contains(b, []byte(`"account":"`+a+`"`)) {
				t.Error("misrouted")
			}
		})
	}
	wg.Wait()
	e.call(t, token+"x", "GET", "/v1/assistant", "", 401)
	e.call(t, e.token(t, "one", "unknown"), "GET", "/v1/assistant", "", 403)
	e.call(t, token, "GET", "/v1/assistant?account=two", "", 403)
	e.call(t, token, "POST", "/v1/requests", strings.Repeat("a", 131073), 413)
	e.service.Registry.Remove(e.service.Registry.Get("one"))
	waitFor(t, func() bool { return c.Ready.Load() && c.Sessions.Load() > 1 })
	e.call(t, token, "GET", "/v1/assistant", "", 200)
	cancel()
	waitFor(t, func() bool { return e.service.Registry.Get("one") == nil })
	e.call(t, token, "GET", "/v1/assistant", "", 503)
	e.call(t, a2, "GET", "/v1/assistant", "", 200)
}
func TestNativeTicketIsSingleUseAndRevocationClosesLiveStream(t *testing.T) {
	e := start(t)
	e.attach(t, "one", agent.Echo{})
	token := e.token(t, "one", "desk")
	phone := e.token(t, "one", "phone")
	var reply struct{ Ticket string }
	if err := json.Unmarshal(e.call(t, token, "POST", "/v1/gateway/tickets", `{"purpose":"interactive"}`, 201), &reply); err != nil {
		t.Fatal(err)
	}
	protocols := "hermes-gateway-v1,hermes-gateway-ticket." + reply.Ticket
	c, err := e.dial(t, "", "/api/ws", protocols)
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	if replay, err := e.dial(t, "", "/api/ws", protocols); err == nil {
		replay.CloseNow()
		t.Fatal("ticket replayed")
	}
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	msg := []byte(`{"id":1,"jsonrpc":"2.0","method":"runtime.describe"}`)
	if err = c.Write(ctx, websocket.MessageText, msg); err != nil {
		t.Fatal(err)
	}
	_, data, err := c.Read(ctx)
	if err != nil || !bytes.Equal(data, msg) {
		t.Fatal(err)
	}
	ev, err := e.dial(t, phone, "/v1/events?after=0", "pa-events-v1")
	if err != nil {
		t.Fatal(err)
	}
	defer ev.CloseNow()
	if _, _, err = ev.Read(ctx); err != nil {
		t.Fatal(err)
	}
	e.call(t, phone, "POST", "/v1/gateway/revoke", `{"device":"desk"}`, 200)
	if _, _, err = c.Read(ctx); err == nil || ctx.Err() != nil {
		t.Fatal("revocation did not close live socket")
	}
	e.call(t, token, "GET", "/v1/assistant", "", 403)
	if _, _, err = ev.Read(ctx); err != nil {
		t.Fatal(err)
	}
	e.call(t, phone, "GET", "/v1/assistant", "", 200)
}
func TestRejectWrongMTLSAndHello(t *testing.T) {
	e := start(t)
	for _, test := range []struct {
		ca      *lab.Authority
		x, a    string
		version uint32
	}{
		{lab.NewCA("wrong"), "pc-one", "one", 1},
		{e.clients, "pc-two", "one", 1},
		{e.clients, "pc-one", "two", 1},
		{e.clients, "pc-one", "one", 2},
	} {
		ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
		tc := &tls.Config{RootCAs: e.servers.Pool(), Certificates: test.ca.Issue(test.x).TLS()}
		client, err := grpc.NewClient(e.addr, grpc.WithTransportCredentials(credentials.NewTLS(tc)))
		if err != nil {
			t.Fatal(err)
		}
		stream, err := wire.NewTunnelClient(client).Connect(ctx)
		if err == nil {
			err = stream.Send(&wire.Frame{Kind: wire.Kind_HELLO, Instance: "pc-one", Account: test.a, Version: test.version})
		}
		if err == nil {
			_, err = stream.Recv()
		}
		if err == nil || ctx.Err() != nil || e.service.Registry.Count() != 0 {
			t.Errorf("unverified tunnel, err=%v", err)
		}
		stop()
		client.Close()
	}
}
