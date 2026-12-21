// Command device-login is a private, pre-enrolled mTLS issuer for MVP clients.
// The platform gateway keeps only the verification key. No enrollment API is
// exposed and the caller cannot choose its account, device or device epoch.
package main

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"personal-agent/platform/internal/access"
	"personal-agent/platform/internal/config"
	"personal-agent/platform/internal/secure"
)

type registration struct {
	Cert    string `json:"cert"`
	Account string `json:"account"`
	Device  string `json:"device"`
	Epoch   uint64 `json:"epoch"`
}
type settings struct {
	Listen     string         `json:"listen"`
	TLS        secure.TLS     `json:"tls"`
	Issuer     string         `json:"issuer"`
	Audience   string         `json:"audience"`
	SigningKey string         `json:"signing_key"`
	MySQL      string         `json:"mysql_file"`
	Devices    []registration `json:"devices"`
	Desktop    *desktopPolicy `json:"desktop,omitempty"`
}

var invalid = errors.New("invalid private issuer settings")

type issuer struct {
	signing  ed25519.PrivateKey
	verifier access.Verifier
	devices  map[[32]byte]access.Person
	check    func(context.Context, access.Person) error
	desktop  *desktopPolicy
	exchange desktopExchange
}

func enrolled(c settings) (*issuer, error) {
	if !config.Local(c.Listen) || c.TLS.CA == "" || c.Issuer == "" || c.Audience == "" || len(c.Devices) == 0 {
		return nil, invalid
	}
	seed, err := os.ReadFile(c.SigningKey)
	if err != nil || len(seed) != ed25519.SeedSize {
		return nil, invalid
	}
	key := ed25519.NewKeyFromSeed(seed)
	s := &issuer{signing: key, verifier: access.Verifier{Issuer: c.Issuer, Audience: c.Audience, Key: key.Public().(ed25519.PublicKey)}, devices: make(map[[32]byte]access.Person)}
	seen := map[access.Person]bool{}
	for _, d := range c.Devices {
		p := access.Person{Account: d.Account, Device: d.Device, Epoch: d.Epoch}
		if !access.Name(p.Account) || !access.Name(p.Device) || p.Epoch == 0 || seen[p] {
			return nil, invalid
		}
		seen[p] = true
		data, err := os.ReadFile(d.Cert)
		b, tail := pem.Decode(data)
		if err != nil || b == nil || b.Type != "CERTIFICATE" || len(tail) != 0 {
			return nil, invalid
		}
		leaf, err := x509.ParseCertificate(b.Bytes)
		if err != nil || leaf.IsCA || len(leaf.ExtKeyUsage) != 1 || leaf.ExtKeyUsage[0] != x509.ExtKeyUsageClientAuth {
			return nil, invalid
		}
		id := sha256.Sum256(leaf.Raw)
		if _, dup := s.devices[id]; dup {
			return nil, invalid
		}
		s.devices[id] = p
	}
	if c.Desktop != nil {
		found := false
		for p := range seen {
			if c.Desktop.forDevice(p) {
				found = true
			}
		}
		if !found {
			return nil, invalid
		}
		s.desktop = c.Desktop
		s.exchange = desktopRPC
	}
	return s, nil
}

const lifetime = 10 * time.Minute

func (s *issuer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	path := r.URL.RequestURI()
	action := desktopRoute(path)
	tokenRoute := path == "/v1/device/token"
	if r.Method != http.MethodPost || (!tokenRoute && action == "") || (tokenRoute && r.ContentLength != 0) || len(r.TransferEncoding) != 0 || r.Header.Get("Origin") != "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.VerifiedChains[0]) == 0 {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	cert := r.TLS.VerifiedChains[0][0]
	p, ok := s.devices[sha256.Sum256(cert.Raw)]
	now := time.Now()
	if !ok || now.Before(cert.NotBefore) || !now.Before(cert.NotAfter) {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	p.Expires = now.Add(lifetime)
	if p.Expires.After(cert.NotAfter) {
		p.Expires = cert.NotAfter
	}
	expires := int64(p.Expires.Sub(now) / time.Second)
	if expires < 60 {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
	defer cancel()
	if err := s.check(ctx, p); err != nil {
		if errors.Is(err, access.ErrDenied) {
			w.WriteHeader(http.StatusForbidden)
		} else {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		return
	}
	if s.desktop.forDevice(p) {
		if !s.authorizeDesktop(ctx, w, r, p, cert, action) {
			return
		}
	} else if !tokenRoute {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	token, err := s.verifier.SignAt(s.signing, p, now)
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"access_token": token, "expires_in": expires, "token_type": "Bearer"})
}
func serve(ctx context.Context) error {
	var c settings
	if err := config.Read("device-login.json", &c); err != nil {
		return invalid
	}
	h, err := enrolled(c)
	if err != nil {
		return err
	}
	tc, err := c.TLS.Config(true)
	if err != nil || tc.ClientAuth != tls.RequireAndVerifyClientCert {
		return invalid
	}
	dsn, err := os.ReadFile(c.MySQL)
	if err != nil {
		return invalid
	}
	dir, err := access.Connect(ctx, strings.TrimSpace(string(dsn)))
	if err != nil {
		return err
	}
	defer dir.Close()
	h.check = dir.Check
	tc.SessionTicketsDisabled = true
	srv := &http.Server{Addr: c.Listen, TLSConfig: tc, Handler: h, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 6 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 12 * time.Second, MaxHeaderBytes: 8192}
	go func() { <-ctx.Done(); _ = srv.Close() }()
	err = srv.ListenAndServeTLS("", "")
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := serve(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
