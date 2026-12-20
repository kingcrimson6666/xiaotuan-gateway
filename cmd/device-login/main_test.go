package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"personal-agent/platform/internal/access"
	"personal-agent/platform/internal/lab"
	"personal-agent/platform/internal/secure"
	"testing"
	"time"
)

func TestPrivateIssuance(t *testing.T) {
	dir := t.TempDir()
	put := func(name string, p []byte) string {
		f := filepath.Join(dir, name)
		if err := os.WriteFile(f, p, 0600); err != nil {
			t.Fatal(err)
		}
		return f
	}
	ca := lab.NewCA("devices")
	a, b := ca.Issue("desktop"), ca.Issue("second")
	c := settings{Listen: "127.0.0.1:26123", Issuer: "private", Audience: "platform", TLS: secure.TLS{CA: put("ca", ca.PEM())}, SigningKey: put("seed", make([]byte, 32)), Devices: []registration{{put("desktop", a.Certificate), "acct", "desk", 4}}}
	s, err := enrolled(c)
	if err != nil {
		t.Fatal(err)
	}
	var failure error
	s.check = func(ctx context.Context, p access.Person) error {
		if p.Device != "desk" || p.Account != "acct" || p.Epoch != 4 {
			t.Fatal("wrong device")
		}
		return failure
	}
	req := func(pair lab.Pair, path string, verified bool) *httptest.ResponseRecorder {
		r := httptest.NewRequest("POST", path, nil)
		if verified {
			cert, e := x509.ParseCertificate(pair.TLS()[0].Certificate[0])
			if e != nil {
				t.Fatal(e)
			}
			r.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{cert}}}
		}
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		return w
	}
	const path = "/v1/device/token"
	if req(a, path, false).Code != 401 || req(b, path, true).Code != 403 || req(a, path+"?device=y", true).Code != 400 {
		t.Fatal("invalid identity or target")
	}
	w := req(a, path, true)
	var data struct {
		Token string `json:"access_token"`
	}
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &data) != nil || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("issue failed")
	}
	p, e := s.verifier.Verify(data.Token)
	if e != nil || p.Account != "acct" || p.Device != "desk" || p.Epoch != 4 || time.Until(p.Expires) > lifetime {
		t.Fatal("bad token")
	}
	failure = access.ErrDenied
	if req(a, path, true).Code != 403 {
		t.Fatal("revocation")
	}
	failure = access.ErrStore
	if req(a, path, true).Code != 503 {
		t.Fatal("dependency failure")
	}
	duplicate := c.Devices[0]
	duplicate.Device = "other"
	c.Devices = append(c.Devices, duplicate)
	if _, e = enrolled(c); e == nil {
		t.Fatal("ambiguous cert")
	}
	c.Devices = c.Devices[:1]
	c.Listen = "0.0.0.0:443"
	if _, e = enrolled(c); e == nil {
		t.Fatal("public issuer")
	}
}
