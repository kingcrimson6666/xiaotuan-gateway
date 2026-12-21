// A single-purpose TLS listener for a privately bound account. It cannot
// provision a device, query the product, or read the enrollment signing key.
package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const maxBody = 8192
const timeout = 135 * time.Second

type quota struct {
	since time.Time
	count int
}
type gate struct {
	mu     sync.Mutex
	byIP   map[string]quota
	total  quota
	active chan struct{}
	auth   func(context.Context, []byte) (int, []byte)
}

func take(q quota, now time.Time, limit int) (quota, bool) {
	if now.Sub(q.since) >= time.Minute {
		q = quota{since: now}
	}
	if q.count >= limit {
		return q, false
	}
	q.count++
	return q, true
}
func (g *gate) allow(ip string, now time.Time) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	q, ok := take(g.byIP[ip], now, 6)
	if !ok {
		return false
	}
	t, ok := take(g.total, now, 18)
	if !ok {
		return false
	}
	if len(g.byIP) >= 128 {
		for addr, v := range g.byIP {
			if now.Sub(v.since) >= time.Minute {
				delete(g.byIP, addr)
			}
		}
	}
	g.byIP[ip] = q
	g.total = t
	return true
}

func (g *gate) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h := w.Header()
	h.Set("Cache-Control", "no-store")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Content-Type", "application/json")
	if r.TLS == nil || r.Method != "POST" || r.RequestURI != "/v1/owner/login" || r.Header.Get("Origin") != "" ||
		!strings.EqualFold(r.Header.Get("Content-Type"), "application/json") || len(r.TransferEncoding) != 0 ||
		r.ContentLength <= 0 || r.ContentLength > maxBody {
		w.WriteHeader(404)
		return
	}
	ip, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil || !g.allow(ip, time.Now()) {
		h.Set("Retry-After", "60")
		w.WriteHeader(429)
		return
	}
	b, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
	defer clear(b)
	if err != nil || int64(len(b)) != r.ContentLength || !json.Valid(b) {
		w.WriteHeader(400)
		return
	}
	select {
	case g.active <- struct{}{}:
		defer func() { <-g.active }()
	default:
		w.WriteHeader(429)
		return
	}
	status, body := g.auth(r.Context(), b)
	switch status {
	case 200:
		if len(body) > 32768 || !json.Valid(body) {
			w.WriteHeader(503)
			return
		}
		_, _ = w.Write(body)
	case 400, 401, 403, 409, 423, 429:
		w.WriteHeader(status)
	default:
		w.WriteHeader(503)
	}
}
func check(ctx context.Context, b []byte) (int, []byte) {
	d := net.Dialer{Timeout: 2 * time.Second}
	path := os.Getenv("XT_CHECK_SOCKET")
	if path == "" {
		path = "/run/xt-owner-check.sock"
	}
	if !filepath.IsAbs(path) {
		return 503, nil
	}
	c, e := d.DialContext(ctx, "unix", path)
	if e != nil {
		return 503, nil
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(timeout))
	if _, e = c.Write(b); e != nil {
		return 503, nil
	}
	if c.(*net.UnixConn).CloseWrite() != nil {
		return 503, nil
	}
	r := bufio.NewReader(io.LimitReader(c, 33000))
	line, e := r.ReadString('\n')
	if e != nil || len(line) != 4 {
		return 503, nil
	}
	status, e := strconv.Atoi(line[:3])
	if e != nil {
		return 503, nil
	}
	body, e := io.ReadAll(r)
	if e != nil {
		return 503, nil
	}
	return status, body
}
func main() {
	cred := os.Getenv("CREDENTIALS_DIRECTORY")
	if os.Getenv("LISTEN_FDS") != "1" || os.Getenv("LISTEN_PID") != strconv.Itoa(os.Getpid()) || cred == "" {
		os.Exit(2)
	}
	fd := os.NewFile(3, "public")
	ln, e := net.FileListener(fd)
	if e != nil {
		os.Exit(2)
	}
	fd.Close()
	g := &gate{byIP: map[string]quota{}, active: make(chan struct{}, 1), auth: check}
	srv := &http.Server{Handler: g, ReadHeaderTimeout: 6 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: timeout + 12*time.Second,
		IdleTimeout: 10 * time.Second, MaxHeaderBytes: 4096, TLSConfig: &tls.Config{MinVersion: tls.VersionTLS13, SessionTicketsDisabled: true},
		ErrorLog: log.New(io.Discard, "", 0)}
	srv.SetKeepAlivesEnabled(false)
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	go func() { <-ctx.Done(); srv.Close() }()
	e = srv.ServeTLS(ln, filepath.Join(cred, "crt"), filepath.Join(cred, "key"))
	if e != nil && !errors.Is(e, http.ErrServerClosed) {
		os.Exit(1)
	}
}
