// Command scale runs only against its own ephemeral gateway and connectors.
// Run in a private Linux network namespace. There is no target URL flag.
package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-sql-driver/mysql"
	"personal-agent/platform/internal/access"
	"personal-agent/platform/internal/agent"
	"personal-agent/platform/internal/config"
	"personal-agent/platform/internal/lab"
	"personal-agent/platform/internal/secure"
	"personal-agent/platform/wire"
)

const localhost = "127.0.0.1"

func must(err error) {
	if err != nil {
		panic(err)
	}
}
func verify(ok bool, why string) {
	if !ok {
		panic(errors.New(why))
	}
}

func ports() []string {
	out := make([]string, 3)
	for i := range out {
		ln, e := net.Listen("tcp4", localhost+":0")
		must(e)
		defer ln.Close()
		out[i] = ln.Addr().String()
	}
	return out
}

func hashFile(file string) string {
	f, err := os.Open(file)
	must(err)
	defer f.Close()
	s := sha256.New()
	_, err = io.Copy(s, f)
	must(err)
	return fmt.Sprintf("%x", s.Sum(nil))
}

func user(i int) string   { return "pa-" + strconv.Itoa(i) }
func device(i int) string { return "desk-" + strconv.Itoa(i) }
func host(i int) string   { return "host-" + strconv.Itoa(i) }

func fixtures(n, k int) []access.Fixture {
	rows := make([]access.Fixture, n)
	for i := range rows {
		rows[i].Binding = access.Binding{Account: user(i), Instance: host(i), Generation: uint64(i + 1)}
		for j := 0; j < k; j++ {
			rows[i].Devices = append(rows[i].Devices, device(j))
		}
	}
	return rows
}

// The fixture account can only use the disposable socket made by isolated-mysql.sh.
// This code does not accept a server address or a production database name.
func testDatabase(ctx context.Context, rows []access.Fixture) (string, *sql.DB) {
	dsn := os.Getenv("AG_TEST_DSN")
	c, e := mysql.ParseDSN(dsn)
	verify(e == nil && c.Net == "unix" && c.User == "ag_test" && c.DBName == "ag_test" && c.Passwd != "" && filepath.Base(c.Addr) == "test.sock" && strings.HasPrefix(filepath.Base(filepath.Dir(c.Addr)), "ag-mysql.") && filepath.Dir(filepath.Dir(c.Addr)) == filepath.Clean(os.Getenv("AG_MYSQL_TMP")) && filepath.IsAbs(c.Addr), "expected a private AG_TEST_DSN")
	info, e := os.Stat(filepath.Dir(c.Addr))
	verify(e == nil && info.Mode().Perm()&0077 == 0 && info.Sys().(*syscall.Stat_t).Uid == uint32(os.Getuid()), "unsafe database fixture")
	store, e := access.Connect(ctx, dsn)
	must(e)
	defer store.Close()
	must(store.Init(ctx))
	db, e := sql.Open("mysql", dsn)
	must(e)
	// Reuse the same deterministic synthetic rows in repeated trials.
	for start := 0; start < len(rows); start += 100 {
		var u, d, b []string
		for _, r := range rows[start:min(start+100, len(rows))] {
			u = append(u, fmt.Sprintf("('%s')", r.Account))
			b = append(b, fmt.Sprintf("('%s','%s')", r.Account, r.Instance))
			for _, id := range r.Devices {
				d = append(d, fmt.Sprintf("('%s','%s')", r.Account, id))
			}
		}
		for _, q := range []string{"ag_users(account) VALUES " + strings.Join(u, ","), "ag_bindings(account,instance) VALUES " + strings.Join(b, ","), "ag_devices(account,device) VALUES " + strings.Join(d, ",")} {
			_, err := db.ExecContext(ctx, "INSERT IGNORE INTO "+q)
			must(err)
		}
	}
	return dsn, db
}

type sandbox struct {
	cycling    bool
	mix        *stress
	endNode    []context.CancelFunc
	ended      []chan struct{}
	ctx        context.Context
	cancel     context.CancelFunc
	root       string
	cmd        *exec.Cmd
	api, admin string
	net        *http.Client
	peers      []*http.Client
	stats      *http.Client
	db         *sql.DB
	verifier   access.Verifier
	private    ed25519.PrivateKey
	nodes      []*agent.Connector
	wg         sync.WaitGroup
	events     []eventFeed
	guards     atomic.Int64
	dbCount    int64
	jobs       []devicePair
	pid        int
}

func (s *sandbox) put(n string, b []byte) string {
	p := filepath.Join(s.root, n)
	must(os.WriteFile(p, b, 0600))
	return p
}
func (s *sandbox) dbStatus() int64 {
	if s.db == nil {
		return 0
	}
	var key string
	var n int64
	must(s.db.QueryRowContext(s.ctx, "SHOW GLOBAL STATUS LIKE 'Com_select'").Scan(&key, &n))
	return n
}
func waitFor(ctx context.Context, d time.Duration, pred func() bool) bool {
	end := time.Now().Add(d)
	for ctx.Err() == nil && time.Now().Before(end) {
		if pred() {
			return true
		}
		time.Sleep(25 * time.Millisecond)
	}
	return false
}

func (s *sandbox) start(parent context.Context, o options, r *result) {
	verify(os.Getuid() != 0, "unprivileged user required")
	ni, e := net.Interfaces()
	must(e)
	for _, v := range ni {
		verify(v.Flags&net.FlagUp == 0 || v.Flags&net.FlagLoopback != 0, "requires a private loopback namespace")
	}
	s.cycling = o.Cycles != 0
	s.ctx, s.cancel = context.WithCancel(parent)
	s.root, e = os.MkdirTemp("", "pa-isolated-")
	must(e)
	binary, e := filepath.Abs(o.Gateway)
	must(e)
	r.GatewaySHA = hashFile(binary)
	exe, e := os.Executable()
	must(e)
	r.DriverSHA = hashFile(exe)
	list := ports()
	ca := lab.NewCA("temporary gateway")
	clients := lab.NewCA("temporary computers")
	server := ca.Issue("")
	pair := secure.TLS{Cert: s.put("server.crt", server.Certificate), Key: s.put("key", server.Private)}
	pub, key, e := ed25519.GenerateKey(rand.Reader)
	must(e)
	s.verifier = access.Verifier{Issuer: "load-only", Audience: "private-gateway", Key: pub}
	s.private = key
	rows := fixtures(o.Accounts, o.Devices)
	c := config.Gateway{StreamLimit: o.StreamLimit, HTTPS: list[0], GRPC: list[1], Admin: list[2], Public: pair, Private: pair, Key: s.put("public", pub), Issuer: s.verifier.Issuer, Audience: s.verifier.Audience, Profiling: o.Profile}
	c.Private.CA = s.put("ca.crt", clients.PEM())
	if o.MySQL {
		dsn, db := testDatabase(s.ctx, rows)
		s.db = db
		c.MySQL = s.put("mysql", []byte(dsn))
		must(db.QueryRowContext(s.ctx, "SELECT VERSION()").Scan(&r.MySQLVersion))
	} else {
		c.Fixed = rows
	}
	data, e := json.Marshal(c)
	must(e)
	file := s.put("gateway.json", data)
	s.api = "https://" + c.HTTPS
	s.admin = "http://" + c.Admin
	s.net = &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: ca.Pool(), MinVersion: tls.VersionTLS13}, DisableCompression: true, MaxIdleConnsPerHost: 64}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	// Each client uses a fixed, independent loopback address. We never
	// spoof proxy headers and the gateway retains all request limits.
	s.peers = append(s.peers, s.net)
	for i := 1; i < o.Peers; i++ {
		transport := s.net.Transport.(*http.Transport).Clone()
		dialer := net.Dialer{Timeout: 8 * time.Second, LocalAddr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, byte(1+i))}}
		transport.DialContext = dialer.DialContext
		s.peers = append(s.peers, &http.Client{Transport: transport, CheckRedirect: s.net.CheckRedirect})
	}
	s.stats = &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableCompression: true}}
	s.cmd = exec.Command(binary, "-config", file)
	s.cmd.Dir = s.root
	s.cmd.Env = []string{"PATH=/usr/bin:/bin", "GOMAXPROCS=" + strconv.Itoa(o.Procs), "GOMEMLIMIT=" + o.GatewayMem, "GOGC=" + strconv.Itoa(o.GC)}
	// The launcher can limit a *child* before Go starts, leaving the load
	// generator and the database on separate CPUs. No privileged calls.
	cpus, quota := "0,2", "200000 100000"
	if o.Reference {
		cpus, quota = "0-3", "400000 100000"
		verify(os.Getenv("PA_PERF_EDGE") != "", "isolation failed")
	}
	if o.Split {
		verify(os.Getenv("PA_PERF_EDGE") == "" && readResources(os.Getpid()).Cpus == "0", "isolation failed")
		s.cmd.Path = "/usr/bin/taskset"
		s.cmd.Args = []string{"taskset", "-c", "1", binary, "-config", file}
	}
	if v := os.Getenv("PA_PERF_EDGE"); v != "" {
		verify(strings.HasPrefix(v, "/sys/fs/cgroup/") && filepath.Base(v) == "edge", "expected an allocated edge cgroup")
		s.cmd.Env = append(s.cmd.Env, "PA_PERF_EDGE="+v)
		s.cmd.Path = "/bin/bash"
		s.cmd.Args = []string{"bash", "-euc", `echo 0 > "$PA_PERF_EDGE/cgroup.procs";exec taskset -c "$3" "$1" -config "$2"`, "run", binary, file, cpus}
	}
	s.cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGTERM}
	must(s.cmd.Start())
	s.pid = s.cmd.Process.Pid
	verify(waitFor(s.ctx, 7*time.Second, func() bool { m := s.scrape(); _, ok := m["ag_agents"]; return ok }), "gateway start failed")
	if o.StreamLimit > 0 {
		verify(os.Getenv("PA_PERF_EDGE") != "" && s.scrape()["ag_wss_capacity"] == int64(o.StreamLimit), "isolation failed")
	}
	r.Start = readResources(s.pid)
	if os.Getenv("PA_PERF_EDGE") != "" {
		verify(o.Procs >= 2 && r.Start.Cpus == cpus && r.Start.Max == 2147483648 && r.Start.CPUQuota == quota, "isolation failed")
	}
	if o.Split {
		verify(r.Start.Cpus == "1", "isolation failed")
	}
	if o.Mixed {
		s.mix = &stress{merged: o.Merge, first: o.Active - max(1, o.Active/100), last: o.Active, size: o.Size, resume: make(chan struct{})}
	}
	s.events = make([]eventFeed, o.Accounts*o.Devices)
	s.jobs = make([]devicePair, len(s.events))
	s.nodes = make([]*agent.Connector, o.Accounts)
	if o.Fault != "" {
		s.endNode = make([]context.CancelFunc, o.Accounts)
		s.ended = make([]chan struct{}, o.Accounts)
	}
	pool := ca.Pool()
	for i, v := range rows {
		node := &agent.Connector{Account: v.Account, Instance: v.Instance, Address: c.GRPC, TLS: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13, Certificates: clients.Issue(v.Instance).TLS()}, Backend: &identityEcho{mix: s.mix, offset: i * o.Devices, feeds: s.events[i*o.Devices : (i+1)*o.Devices], bad: &s.guards}}
		s.nodes[i] = node
		if o.Fault != "" {
			s.startNode(i)
		} else {
			s.wg.Go(func() { _ = node.Run(s.ctx) })
		}
		if (i+1)%48 == 0 {
			time.Sleep(15 * time.Millisecond)
		}
	}
	verify(waitFor(s.ctx, 45*time.Second, func() bool {
		for _, n := range s.nodes {
			if !n.Ready.Load() {
				return false
			}
		}
		return true
	}), "connector registration timeout")
	for i := range s.jobs {
		now := time.Now()
		sig, e := s.verifier.SignAt(key, access.Person{Account: user(i / o.Devices), Device: device(i % o.Devices), Epoch: 1, Expires: now.Add(14 * time.Minute)}, lab.FixtureIssuedAt(now))
		must(e)
		s.jobs[i].auth = "Bearer " + sig
	}
}

func (s *sandbox) close() {
	if s.cancel != nil {
		s.cancel()
	}
	for _, client := range s.peers {
		client.CloseIdleConnections()
	}
	if s.stats != nil {
		s.stats.CloseIdleConnections()
	}
	if s.cmd != nil && s.cmd.Process != nil {
		_ = s.cmd.Process.Signal(syscall.SIGTERM)
		t := time.AfterFunc(8*time.Second, func() { _ = s.cmd.Process.Kill() })
		_ = s.cmd.Wait()
		t.Stop()
	}
	s.wg.Wait()
	if s.db != nil {
		s.db.Close()
	}
	if s.root != "" {
		os.RemoveAll(s.root)
	}
}

type identityEcho struct {
	mix    *stress
	offset int
	feeds  []eventFeed
	bad    *atomic.Int64
}
type eventFeed struct{ ch atomic.Pointer[eventStream] }
type eventStream struct {
	id   int
	send chan []byte
}

func (v *eventStream) Read(ctx context.Context) ([]byte, error) {
	select {
	case b := <-v.send:
		return b, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func (v *eventStream) Write(context.Context, []byte) error { return errors.New("read only") }
func (v *eventStream) Close()                              {}
func (b *identityEcho) id(d string) int {
	for i := range b.feeds {
		if device(i) == d {
			return b.offset + i
		}
	}
	b.bad.Add(1)
	return -1
}
func (b *identityEcho) Open(ctx context.Context, f *wire.Frame) (agent.Channel, error) {
	id := b.id(f.Device)
	if id < 0 {
		return nil, access.ErrDenied
	}
	if f.Path == "/api/ws" {
		return &guarded{id: id, q: make(chan []byte, 8), bad: b.bad}, nil
	}
	e := &eventStream{id: id, send: make(chan []byte, 4)}
	b.feeds[id-b.offset].ch.Store(e)
	return e, nil
}

func (b *identityEcho) Call(ctx context.Context, f *wire.Frame) (int, []byte) {
	id := b.id(f.Device)
	if b.mix != nil && id >= 0 {
		switch {
		case f.Method == "GET" && f.Path == ctrlReplay:
			if p, ok := b.mix.ledger.Load(id); ok {
				return 200, p.([]byte)
			}
			return 404, nil
		case f.Method == "GET" && f.Path == ctrlApproval:
			return 200, packet(id, 128)
		case f.Method == "POST" && f.Path == ctrlSubmit && bytes.Equal(f.Payload, packet(id, 128)):
			if _, exists := b.mix.ledger.LoadOrStore(id, bytes.Clone(f.Payload)); exists {
				return 409, nil
			}
			return 200, f.Payload
		}
	}
	if id < 0 || !bytes.HasPrefix(f.Payload, header(id)) {
		b.bad.Add(1)
		return 403, nil
	}
	return 200, f.Payload
}

type guarded struct {
	id  int
	q   chan []byte
	bad *atomic.Int64
}

func (g *guarded) Read(ctx context.Context) ([]byte, error) {
	select {
	case data := <-g.q:
		return data, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func (g *guarded) Write(ctx context.Context, data []byte) error {
	if !belongs(data, g.id) {
		g.bad.Add(1)
		return errors.New("identity mismatch")
	}
	select {
	case g.q <- data:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (g *guarded) Close() {}
