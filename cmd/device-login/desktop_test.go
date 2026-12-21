package main

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"personal-agent/platform/internal/access"
	"personal-agent/platform/internal/lab"
	"strings"
	"testing"
)

func TestDesktopIsolation(t *testing.T) {
	ca := lab.NewCA("pilot")
	desk := ca.Issue("desk")
	phone := ca.Issue("phone")
	pub, key, _ := ed25519.GenerateKey(nil)
	s := issuer{signing: key, verifier: access.Verifier{Issuer: "test", Audience: "test", Key: pub},
		devices: make(map[[32]byte]access.Person), desktop: &desktopPolicy{"a", "desk"},
		check: func(context.Context, access.Person) error { return nil }}
	var calls int
	s.exchange = func(ctx context.Context, action, binding string, data json.RawMessage) (int, []byte) {
		calls++
		if len(binding) != 64 {
			t.Fatal("missing mTLS binding")
		}
		if action == "resume" && !strings.Contains(string(data), strings.Repeat("x", 43)) {
			return 401, nil
		}
		return 200, []byte(`{"status":200}`)
	}
	ask := func(dev, path, sess string) int {
		pair := desk
		if dev != "desk" {
			pair = phone
		}
		cert, _ := x509.ParseCertificate(pair.TLS()[0].Certificate[0])
		s.devices[sha256.Sum256(cert.Raw)] = access.Person{Account: "a", Device: dev, Epoch: 1}
		body := ""
		if path != "/v1/device/token" {
			body = "{}"
		}
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{cert}}}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Xiaotuan-Session", sess)
		w := httptest.NewRecorder()
		s.ServeHTTP(w, req)
		return w.Code
	}
	if ask("desk", "/v1/device/token", "") != 401 || ask("phone", "/v1/desktop/login", "") != 403 || calls != 0 {
		t.Fatal("isolation")
	}
	if ask("phone", "/v1/device/token", "") != 200 || calls != 0 {
		t.Fatal("mobile regression")
	}
	if ask("desk", "/v1/desktop/login", "") != 200 || ask("desk", "/v1/device/token", strings.Repeat("z", 43)) != 401 || ask("desk", "/v1/device/token", strings.Repeat("x", 43)) != 200 || calls != 3 {
		t.Fatal("session binding")
	}
}
