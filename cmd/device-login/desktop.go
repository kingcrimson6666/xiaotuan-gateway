package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"personal-agent/platform/internal/access"
)

type desktopPolicy struct {
	Account string `json:"account"`
	Device  string `json:"device"`
}

func (p *desktopPolicy) forDevice(user access.Person) bool {
	return p != nil && p.Account == user.Account && p.Device == user.Device
}

type desktopExchange func(context.Context, string, string, json.RawMessage) (int, []byte)

func desktopRoute(path string) string {
	switch path {
	case "/v1/desktop/login":
		return "login"
	case "/v1/desktop/password":
		return "password"
	case "/v1/desktop/resume":
		return "resume"
	case "/v1/desktop/logout":
		return "logout"
	}
	return ""
}

// The binding is derived entirely from the verified client certificate and
// directory. Neither the login alias nor the payload can select a new device.
func (s *issuer) authorizeDesktop(ctx context.Context, w http.ResponseWriter, r *http.Request, p access.Person, cert *x509.Certificate, action string) bool {
	binding := fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%s/%s/%d/%x", p.Account, p.Device, p.Epoch, sha256.Sum256(cert.Raw)))))
	var data []byte
	redeem := action == ""
	if redeem {
		sess := r.Header.Get("X-Xiaotuan-Session")
		if len(sess) != 43 {
			w.WriteHeader(401)
			return false
		}
		data, _ = json.Marshal(map[string]string{"session": sess})
		action = "resume"
	} else {
		if r.ContentLength <= 0 || r.ContentLength > 6144 || r.Header.Get("Content-Type") != "application/json" {
			w.WriteHeader(400)
			return false
		}
		var err error
		data, err = io.ReadAll(io.LimitReader(r.Body, 6145))
		if err != nil || int64(len(data)) != r.ContentLength || !json.Valid(data) {
			w.WriteHeader(400)
			return false
		}
	}
	defer clear(data)
	status, reply := s.exchange(ctx, action, binding, data)
	defer clear(reply)
	if status != 200 {
		switch status {
		case 400, 401, 403, 409, 422, 429:
			w.WriteHeader(status)
		default:
			w.WriteHeader(503)
		}
		return false
	}
	if redeem {
		return true
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(reply)
	return false
}

func desktopRPC(ctx context.Context, action, binding string, data json.RawMessage) (int, []byte) {
	d := net.Dialer{Timeout: time.Second}
	path := os.Getenv("XT_DESKTOP_SOCKET")
	if path == "" {
		path = "/run/xt-desktop-account.sock"
	}
	if !filepath.IsAbs(path) {
		return 503, nil
	}
	c, err := d.DialContext(ctx, "unix", path)
	if err != nil {
		return 503, nil
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	body, err := json.Marshal(map[string]any{"action": action, "binding": binding, "data": data})
	if err != nil {
		return 400, nil
	}
	defer clear(body)
	if _, err = io.Copy(c, bytes.NewReader(body)); err != nil {
		return 503, nil
	}
	if c.(*net.UnixConn).CloseWrite() != nil {
		return 503, nil
	}
	out, err := io.ReadAll(io.LimitReader(c, 2048))
	var result struct {
		Status  int    `json:"status"`
		Session string `json:"session,omitempty"`
		Until   int64  `json:"until,omitempty"`
	}
	if err != nil || json.Unmarshal(out, &result) != nil {
		return 503, nil
	}
	if result.Status != 200 {
		return result.Status, nil
	}
	if action == "login" && len(result.Session) != 43 {
		return 503, nil
	}
	if action != "login" {
		result.Session = ""
	}
	safe, _ := json.Marshal(result)
	return result.Status, safe
}
