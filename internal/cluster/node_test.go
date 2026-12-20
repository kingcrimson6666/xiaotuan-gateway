package cluster

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gomodule/redigo/redis"

	"personal-agent/platform/internal/access"
	"personal-agent/platform/internal/lab"
	"personal-agent/platform/internal/pipe"
)

func TestPeerRequiresItsOwnCertificateAndLocalOrTLSRedis(t *testing.T) {
	for _, rc := range []RedisConfig{
		{Namespace: "ok", Address: "127.0.0.1:6379"}, {Namespace: "", Socket: "/tmp/unreachable"},
		{Namespace: "ok", Socket: "relative.sock"}, {Namespace: "ok", Address: "other:6379", Socket: "/tmp/r"},
	} {
		if p, err := pool(rc); err == nil {
			p.Close()
			t.Fatal("unsafe config accepted")
		}
	}
	n := &Node{}
	r := httptest.NewRequest("GET", "https://example.invalid/v1/assistant", nil)
	r.Header.Set(hop, "untrusted")
	w := httptest.NewRecorder()
	n.PeerHandler(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Fatal("no peer identity") })).ServeHTTP(w, r)
	if w.Code != 403 {
		t.Fatal(w.Code)
	}
}
func fixture(t *testing.T) *Node {
	t.Helper()
	bin := os.Getenv("AG_TEST_REDIS_BIN")
	if bin == "" {
		t.Skip("explicit isolated Redis executable not specified")
	}
	if !filepath.IsAbs(bin) {
		t.Fatal("an absolute Redis binary path is required")
	}
	dir := t.TempDir()
	sock := filepath.Join(dir, "r.sock")
	cmd := exec.Command(bin, "--port", "0", "--unixsocket", sock, "--dir", dir, "--save", "", "--appendonly", "no", "--unixsocketperm", "700")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	n := &Node{cfg: Config{Node: "east", Redis: RedisConfig{Namespace: "test", Socket: sock}}, ttl: 10 * time.Second}
	var err error
	n.pool, err = pool(n.cfg.Redis)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Close)
	for range 100 {
		if v, err := redis.String(n.do(t.Context(), "PING")); err == nil && v == "PONG" {
			return n
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("isolated redis unavailable")
	return nil
}
func TestExpiredLeaseCannotRenewOrDeleteANewerOwner(t *testing.T) {
	n := fixture(t)
	ctx := t.Context()
	b := access.Binding{Account: "one", Instance: "pc-one", Generation: 1}
	old := pipe.NewLink(b.Account, b.Instance, 1)
	l, err := n.Claim(ctx, b, old)
	if err != nil || !l.Refresh(ctx) {
		t.Fatal("first registration", err)
	}
	if _, err := n.Claim(ctx, b, pipe.NewLink("one", "pc-one", 1)); err == nil {
		t.Fatal("duplicate owner")
	}
	key := n.key("owner", b.Account)
	if v, err := redis.Int(n.do(ctx, "PEXPIRE", key, 1)); v != 1 || err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		if v, _ := redis.Int(n.do(ctx, "EXISTS", key)); v == 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	current := pipe.NewLink("one", "pc-one", 1)
	latest, err := n.Claim(ctx, b, current)
	if err != nil || !latest.Refresh(ctx) {
		t.Fatal(err)
	}
	if l.Refresh(ctx) {
		t.Fatal("stale renewal")
	}
	r := httptest.NewRequest("GET", "https://example.invalid/v1/assistant", nil)
	p := access.Person{Account: "one", Device: "d", Epoch: 1, Expires: time.Now().Add(time.Minute)}
	w := httptest.NewRecorder()
	if !n.Proxy(w, r, b, old, p) || w.Code != 503 {
		t.Fatal("old connector used")
	}
	if n.Proxy(httptest.NewRecorder(), r, b, current, p) {
		t.Fatal("new owner not reached")
	}
	l.Release(ctx)
	if !latest.Refresh(ctx) {
		t.Fatal("stale release deleted new owner")
	}
	latest.Release(ctx)
	if latest.Refresh(ctx) {
		t.Fatal("renewed after release")
	}
}
func TestAtomicTicketConsumeAndHandoffIdentity(t *testing.T) {
	n := fixture(t)
	ctx := t.Context()
	p := access.Person{Account: "one", Device: "desk", Epoch: 9, Expires: time.Now().Add(time.Minute)}
	key, err := n.IssueTicket(ctx, p, "interactive")
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var count atomic.Int32
	for range 16 {
		wg.Go(func() {
			got, err := n.TakeTicket(ctx, key, "interactive")
			if err == nil {
				if !got.Expires.Equal(p.Expires) || got.Epoch != 9 || got.Device != p.Device {
					t.Error("grant changed")
				}
				count.Add(1)
			}
		})
	}
	wg.Wait()
	if count.Load() != 1 {
		t.Fatal("replayed token", count.Load())
	}
	n.peers = map[string]*http.Transport{"west": {}}
	r := httptest.NewRequest("GET", "https://east.peer.internal/v1/assistant", nil)
	leaf := lab.NewCA("peers").Peer("west").TLS()[0].Leaf
	r.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{leaf}}}
	once := func() string {
		id, err := n.mint(ctx, "hop", grant{Who: p, From: "west", To: "east", Fence: "fixture", Request: digest(r)}, 5)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	check := func(path, id string, expect int) {
		t.Helper()
		rr := r.Clone(context.Background())
		rr.URL.Path = path
		rr.Header.Set(hop, id)
		w := httptest.NewRecorder()
		n.PeerHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			who, ok := n.Imported(r)
			if !ok || who.Device != p.Device || r.Header.Get(hop) != "" {
				t.Fatal("invalid imported identity")
			}
			w.WriteHeader(204)
		})).ServeHTTP(w, rr)
		if w.Code != expect {
			t.Fatalf("%d want %d", w.Code, expect)
		}
	}
	key = once()
	check("/v1/assistant", key, 204)
	check("/v1/assistant", key, 403)
	check("/v1/native/bindings", once(), 403)
	check("/v1/gateway/unbind", once(), 403)
}
