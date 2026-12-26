// Command gateway is the public HTTPS service and the private mTLS ingress.
package main

import (
	"context"
	"crypto/ed25519"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"personal-agent/platform/internal/access"
	"personal-agent/platform/internal/cluster"
	"personal-agent/platform/internal/config"
	"personal-agent/platform/internal/relay"
	"strings"
	"syscall"
	"time"
)

func serve(ctx context.Context, path string) error {
	var c config.Gateway
	if err := config.Read(path, &c); err != nil {
		return err
	}
	pub, err := c.Public.Config(true)
	if err != nil {
		return err
	}
	mtls, err := c.Private.Config(true)
	if err != nil {
		return err
	}
	if c.Private.CA == "" || c.Issuer == "" || c.Audience == "" || c.Admin != "" && !config.Local(c.Admin) {
		return errors.New("invalid trust settings")
	}
	key, err := os.ReadFile(c.Key)
	if err != nil || len(key) != ed25519.PublicKeySize {
		return errors.New("expected raw Ed25519 public key")
	}
	var d access.Directory
	if len(c.Fixed) > 0 {
		if !config.Local(c.HTTPS) || !config.Local(c.GRPC) || c.MySQL != "" {
			return errors.New("fixture requires loopback")
		}
		d, err = access.NewFixed(c.Fixed)
		if err != nil {
			return err
		}
	} else {
		data, err := os.ReadFile(c.MySQL)
		if err != nil {
			return errors.New("mysql file missing")
		}
		db, err := access.Connect(ctx, strings.TrimSpace(string(data)))
		if err != nil {
			return err
		}
		defer db.Close()
		d = db
	}
	service, err := relay.NewWithStreamLimit(d, access.Verifier{Issuer: c.Issuer, Audience: c.Audience, Key: key}, c.StreamLimit)
	if err != nil {
		return err
	}
	g := service.GRPC(mtls)
	private, err := net.Listen("tcp", c.GRPC)
	if err != nil {
		return err
	}
	defer private.Close()
	public, err := net.Listen("tcp", c.HTTPS)
	if err != nil {
		return err
	}
	defer public.Close()
	h := &http.Server{Handler: service.Handler(), TLSConfig: pub, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 12 * time.Second, WriteTimeout: 40 * time.Second, IdleTimeout: 70 * time.Second, MaxHeaderBytes: 16384}
	var admin *http.Server
	errs := make(chan error, 4)
	var peer *http.Server
	if c.Cluster != nil {
		if len(c.Fixed) > 0 {
			return errors.New("cluster requires shared MySQL")
		}
		n, tc, err := cluster.New(ctx, *c.Cluster)
		if err != nil {
			return err
		}
		defer n.Close()
		service.Cluster = n
		ln, err := net.Listen("tcp", c.Cluster.Listen)
		if err != nil {
			return err
		}
		peer = &http.Server{Handler: n.PeerHandler(service.Handler()), TLSConfig: tc, ReadHeaderTimeout: 4 * time.Second, ReadTimeout: 12 * time.Second, WriteTimeout: 40 * time.Second, IdleTimeout: 75 * time.Second, MaxHeaderBytes: 16384}
		defer peer.Close()
		go func() { errs <- peer.ServeTLS(ln, "", "") }()
	}
	if c.Admin != "" {
		mux := http.NewServeMux()
		mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
		mux.HandleFunc("GET /readyz", service.Ready)
		mux.HandleFunc("GET /metrics", service.Metrics)
		if c.Profiling {
			mux.HandleFunc("GET /debug/pprof/", pprof.Index)
			mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
			mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
		}
		admin = &http.Server{Addr: c.Admin, Handler: mux, ReadHeaderTimeout: 3 * time.Second, IdleTimeout: 10 * time.Second}
		go func() { errs <- admin.ListenAndServe() }()
		defer admin.Close()
	}
	go func() { errs <- g.Serve(private) }()
	go func() { errs <- h.ServeTLS(service.PublicIngress(public), "", "") }()
	slog.Info("gateway ready", "https", public.Addr(), "tunnel", private.Addr(), "fixture", len(c.Fixed) > 0)
	select {
	case <-ctx.Done():
	case err = <-errs:
	}
	service.BeginDrain()
	// Bound the complete shutdown, not each listener independently. Preserve
	// the tunnel for admitted calls (31 s budget), then release WSS and gRPC.
	closing, cancel := context.WithTimeout(context.Background(), 33*time.Second)
	defer cancel()
	if e := shutdownHTTP(closing, h, peer); e != nil {
		slog.Warn("HTTP drain deadline reached")
		err = errors.Join(err, e)
	}
	service.CloseStreams()
	g.Stop()
	return err
}

func shutdownHTTP(ctx context.Context, servers ...*http.Server) error {
	done := make(chan error, len(servers))
	n := 0
	for _, srv := range servers {
		if srv == nil {
			continue
		}
		n++
		go func() {
			err := srv.Shutdown(ctx)
			if err != nil {
				_ = srv.Close()
			}
			done <- err
		}()
	}
	var result error
	for range n {
		result = errors.Join(result, <-done)
	}
	return result
}
func main() {
	f := flag.String("config", "gateway.json", "service configuration")
	flag.Parse()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := serve(ctx, *f); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
