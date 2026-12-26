// Package cluster implements Redis ownership and authenticated one-hop transfer.
// Redis stores short-lived location fences and authorization references only.
// No agent request or response body is stored there.
package cluster

import (
	"context"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gomodule/redigo/redis"
	"personal-agent/platform/internal/access"
	"personal-agent/platform/internal/pipe"
	"personal-agent/platform/internal/relay"
	"personal-agent/platform/internal/secure"
)

type Config struct {
	Node   string            `json:"node"`
	Listen string            `json:"listen"`
	TLS    secure.TLS        `json:"tls"`
	Peers  map[string]string `json:"peers"` // node -> host:port; TLS name always node.peer.internal
	Redis  RedisConfig       `json:"redis"`
}
type RedisConfig struct {
	Socket       string     `json:"socket,omitempty"`
	Address      string     `json:"address,omitempty"`
	User         string     `json:"user,omitempty"`
	PasswordFile string     `json:"password_file,omitempty"`
	TLS          secure.TLS `json:"tls,omitempty"`
	Namespace    string     `json:"namespace"`
}
type Node struct {
	cfg                                         Config
	pool                                        *redis.Pool
	peers                                       map[string]*http.Transport
	ttl                                         time.Duration
	local                                       sync.Map // *pipe.Link -> *lease
	transfers, errors, renewFailures, cancelled atomic.Uint64
}

var unavailable = errors.New("cluster unavailable")

func pool(c RedisConfig) (*redis.Pool, error) {
	if !access.Name(c.Namespace) {
		return nil, unavailable
	}
	network, address := "unix", c.Socket
	opts := []redis.DialOption{redis.DialConnectTimeout(750 * time.Millisecond), redis.DialReadTimeout(time.Second), redis.DialWriteTimeout(time.Second)}
	if c.Address != "" {
		if c.Socket != "" || c.TLS.CA == "" || c.PasswordFile == "" {
			return nil, unavailable
		}
		tlsCfg, err := c.TLS.Config(false)
		if err != nil {
			return nil, unavailable
		}
		opts = append(opts, redis.DialUseTLS(true), redis.DialTLSConfig(tlsCfg))
		network, address = "tcp", c.Address
	} else if !filepath.IsAbs(c.Socket) {
		return nil, unavailable
	}
	if c.PasswordFile != "" {
		data, err := os.ReadFile(c.PasswordFile)
		secret := strings.TrimSpace(string(data))
		if err != nil || secret == "" {
			return nil, unavailable
		}
		opts = append(opts, redis.DialUsername(c.User), redis.DialPassword(secret))
	}
	return &redis.Pool{MaxIdle: 6, MaxActive: 32, IdleTimeout: 60 * time.Second, Wait: true,
		DialContext: func(ctx context.Context) (redis.Conn, error) {
			return redis.DialContext(ctx, network, address, opts...)
		},
	}, nil
}

func New(ctx context.Context, c Config) (*Node, *tls.Config, error) {
	if !access.Instance(c.Node) || c.TLS.CA == "" || c.TLS.Name != "" || len(c.Peers) == 0 {
		return nil, nil, unavailable
	}
	server, err := c.TLS.Config(true)
	if err != nil {
		return nil, nil, unavailable
	}
	client, err := c.TLS.Config(false)
	if err != nil {
		return nil, nil, unavailable
	}
	leaf := server.Certificates[0].Leaf
	if leaf == nil || len(leaf.DNSNames) != 1 || leaf.DNSNames[0] != c.Node+".peer.internal" {
		return nil, nil, unavailable
	}
	n := &Node{cfg: c, ttl: 15 * time.Second, peers: map[string]*http.Transport{}}
	for name, address := range c.Peers {
		host, port, err := net.SplitHostPort(address)
		if !access.Instance(name) || name == c.Node || err != nil || host == "" || port == "" || strings.ContainsAny(address, "@/?#\\\\") {
			return nil, nil, unavailable
		}
		tc := client.Clone()
		tc.ServerName = name + ".peer.internal"
		n.peers[name] = &http.Transport{
			TLSClientConfig: tc, DisableCompression: true, MaxIdleConnsPerHost: 12, IdleConnTimeout: time.Minute,
			ResponseHeaderTimeout: 35 * time.Second, TLSHandshakeTimeout: 4 * time.Second,
			DialContext: (&net.Dialer{Timeout: 3 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		}
	}
	n.pool, err = pool(c.Redis)
	if err != nil {
		return nil, nil, err
	}
	if pong, err := redis.String(n.do(ctx, "PING")); err != nil || pong != "PONG" {
		n.Close()
		return nil, nil, unavailable
	}
	return n, server, nil
}
func (n *Node) PingContext(ctx context.Context) error {
	if pong, err := redis.String(n.do(ctx, "PING")); err != nil || pong != "PONG" {
		return unavailable
	}
	return nil
}

func (n *Node) Close() {
	for _, tr := range n.peers {
		tr.CloseIdleConnections()
	}
	n.pool.Close()
}
func (n *Node) do(ctx context.Context, cmd string, args ...any) (any, error) {
	c, cancel := context.WithTimeout(ctx, 1250*time.Millisecond)
	defer cancel()
	conn, err := n.pool.GetContext(c)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return redis.DoContext(conn, c, cmd, args...)
}
func (n *Node) key(purpose, id string) string {
	return "pa:v1:" + n.cfg.Redis.Namespace + ":" + purpose + ":" + hex.EncodeToString(access.Digest(id))
}

type owner struct {
	Node, Instance, Nonce string
	Generation            uint64
}
type lease struct {
	n          *Node
	link       *pipe.Link
	key, value string
}

func (n *Node) Claim(ctx context.Context, b access.Binding, link *pipe.Link) (relay.Lease, error) {
	if b.Account != link.Account || b.Generation != link.Generation || b.Instance != link.Instance {
		return nil, unavailable
	}
	raw, _ := json.Marshal(owner{n.cfg.Node, b.Instance, access.Secret(), b.Generation})
	l := &lease{n, link, n.key("owner", b.Account), string(raw)}
	// A node, including a second process with the same name, may never replace a
	// live lease. The older owner must disconnect or lose its TTL.
	v, err := redis.String(n.do(ctx, "SET", l.key, l.value, "NX", "PX", n.ttl.Milliseconds()))
	if err != nil || v != "OK" {
		return nil, unavailable
	}
	n.local.Store(link, l)
	return l, nil
}

const renew = `if redis.call("GET",KEYS[1]) == ARGV[1] then return redis.call("PEXPIRE",KEYS[1],ARGV[2]) end return 0`
const release = `if redis.call("GET",KEYS[1]) == ARGV[1] then return redis.call("DEL",KEYS[1]) end return 0`

func (l *lease) Refresh(ctx context.Context) bool {
	ok, err := redis.Int(l.n.do(ctx, "EVAL", renew, 1, l.key, l.value, l.n.ttl.Milliseconds()))
	if err != nil || ok != 1 {
		l.n.renewFailures.Add(1)
		return false
	}
	return true
}
func (l *lease) Release(ctx context.Context) {
	l.n.local.CompareAndDelete(l.link, l)
	_, _ = l.n.do(ctx, "EVAL", release, 1, l.key, l.value)
}

type grant struct {
	Who             access.Person
	Purpose         string
	From, To, Fence string
	Request         string // hash of method and request URI
}

func (n *Node) mint(ctx context.Context, scope string, g grant, ttl int) (string, error) {
	id := access.Secret()
	data, err := json.Marshal(g)
	if err != nil {
		return "", err
	}
	reply, err := redis.String(n.do(ctx, "SET", n.key(scope, id), data, "NX", "EX", ttl))
	if err != nil || reply != "OK" {
		return "", unavailable
	}
	return id, nil
}

// Consume in a single atomic Redis operation, including on Redis 6.0
// (no GETDEL). A wrong type or a failed deletion cannot yield a grant.
const consumeOnce = `local v=redis.call("GET", KEYS[1])
if v and redis.call("DEL",KEYS[1])==1 then return v end
return false`

func (n *Node) consume(ctx context.Context, scope, id string) (g grant, err error) {
	if len(id) != 43 {
		return g, unavailable
	}
	data, err := redis.Bytes(n.do(ctx, "EVAL", consumeOnce, 1, n.key(scope, id)))
	if err != nil || json.Unmarshal(data, &g) != nil || !access.Name(g.Who.Account) || !access.Name(g.Who.Device) ||
		!g.Who.Expires.After(time.Now()) || g.Who.Epoch == 0 {
		return grant{}, unavailable
	}
	return g, nil
}
func (n *Node) IssueTicket(ctx context.Context, p access.Person, purpose string) (string, error) {
	return n.mint(ctx, "ticket", grant{Who: p, Purpose: purpose}, 15)
}
func (n *Node) TakeTicket(ctx context.Context, id, purpose string) (access.Person, error) {
	g, err := n.consume(ctx, "ticket", id)
	if err != nil || g.Purpose != purpose {
		return access.Person{}, access.ErrDenied
	}
	return g.Who, nil
}
