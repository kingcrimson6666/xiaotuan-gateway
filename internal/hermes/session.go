// Package hermes keeps all private product credentials and native grants on
// the user's cloud computer. Only a restricted local helper can issue grants.
package hermes

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"personal-agent/platform/internal/access"
)

var unavailable = errors.New("local service unavailable")
var denied = errors.New("native access denied")

type Config struct {
	Python        string   `json:"python"`
	Helper        string   `json:"helper"`
	ProductConfig string   `json:"product_config"`
	Devices       []string `json:"devices"`
}
type descriptor struct {
	Product      int      `json:"productPort"`
	Gateway      int      `json:"gatewayPort"`
	Cookie       string   `json:"cookie"`
	Profile      string   `json:"profile_id"`
	Instance     string   `json:"instance_id"`
	Epoch        any      `json:"authority_epoch"`
	Protocol     int      `json:"runtime_protocol"`
	Capabilities []string `json:"capabilities"`
}

func (d descriptor) public() []byte {
	// Keep the backend instance identity; never return the local ports or cookie.
	b, _ := json.Marshal(map[string]any{"instance_id": d.Instance,
		"authority_epoch": d.Epoch, "runtime_protocol": d.Protocol,
		"capabilities": d.Capabilities, "profile_id": fmt.Sprintf("pa-%x", access.Digest(d.Profile)[:12])})
	return b
}

type Backend struct {
	sessions map[string]*session
	client   *http.Client
}

func New(account string, c Config) (*Backend, error) {
	if !access.Name(account) || len(c.Devices) == 0 || !filepath.IsAbs(c.Python) || !filepath.IsAbs(c.Helper) || !filepath.IsAbs(c.ProductConfig) {
		return nil, unavailable
	}
	b := &Backend{sessions: make(map[string]*session), client: &http.Client{
		Transport:     &http.Transport{MaxConnsPerHost: 36, MaxIdleConnsPerHost: 6, IdleConnTimeout: 30 * time.Second, ResponseHeaderTimeout: 24 * time.Second, DisableCompression: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
	for _, device := range c.Devices {
		if !access.Name(device) || b.sessions[device] != nil {
			return nil, unavailable
		}
		b.sessions[device] = &session{cfg: c, account: account, device: device}
	}
	return b, nil
}
func (b *Backend) Close() {
	b.client.CloseIdleConnections()
	for _, s := range b.sessions {
		s.mu.Lock()
		s.closed = true
		s.reset()
		s.mu.Unlock()
	}
}

type session struct {
	cfg             Config
	account, device string
	mu              sync.Mutex
	cmd             *exec.Cmd
	input           io.WriteCloser
	scanner         *bufio.Scanner
	desc            descriptor
	serial          uint64
	closed          bool
}

func (s *session) reset() {
	if s.cmd != nil {
		_ = s.input.Close()
		_ = s.cmd.Process.Kill()
		_ = s.cmd.Wait()
	}
	s.cmd = nil
	s.desc = descriptor{}
}

// grant serializes only local helper calls, never an HTTP or WebSocket response.
func (s *session) grant(ctx context.Context, purpose string) (descriptor, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || ctx.Err() != nil {
		return descriptor{}, "", unavailable
	}
	fresh := s.cmd == nil
	if fresh {
		c := s.cfg
		cmd := exec.Command(c.Python, "-B", "-u", c.Helper, "--config", c.ProductConfig, "--device", s.device, "--expected-account", s.account)
		in, err := cmd.StdinPipe()
		if err != nil {
			return descriptor{}, "", err
		}
		out, err := cmd.StdoutPipe()
		if err != nil {
			in.Close()
			return descriptor{}, "", err
		}
		if err = cmd.Start(); err != nil {
			in.Close()
			out.Close()
			return descriptor{}, "", err
		}
		s.input = in
		s.scanner = bufio.NewScanner(out)
		s.cmd = cmd
	}
	proc := s.cmd.Process
	timer := time.AfterFunc(10*time.Second, func() { _ = proc.Kill() })
	defer timer.Stop()
	fail := func() (descriptor, string, error) { s.reset(); return descriptor{}, "", unavailable }
	if fresh {
		var d descriptor
		if !s.scanner.Scan() || json.Unmarshal(s.scanner.Bytes(), &d) != nil || d.Product < 1 || d.Product > 65535 || d.Gateway < 1 || d.Gateway > 65535 || d.Product == d.Gateway || d.Protocol != 1 || d.Instance == "" || !slices.Contains(d.Capabilities, "session-authority-v1") || len(d.Cookie) < 12 {
			return fail()
		}
		s.desc = d
	}
	if purpose == "" {
		return s.desc, "", nil
	}
	if purpose != "interactive" && purpose != "native-http" && purpose != "cookie" {
		return fail()
	}
	s.serial++
	req := map[string]any{"id": s.serial, "purpose": purpose, "profile": "default"}
	if json.NewEncoder(s.input).Encode(req) != nil || !s.scanner.Scan() {
		return fail()
	}
	var res struct {
		ID    uint64 `json:"id"`
		Value string `json:"value"`
		Error string `json:"error"`
		Stage string `json:"stage"`
	}
	if json.Unmarshal(s.scanner.Bytes(), &res) != nil || res.ID != s.serial {
		return fail()
	}
	if res.Error != "" {
		if purpose == "native-http" && res.Value == "" {
			switch res.Error {
			case "denied", "owner_changed":
				return descriptor{}, "", &admissionFailure{"denied", denied}
			case "unavailable":
				switch res.Stage {
				case "authority", "mint", "registration":
					return descriptor{}, "", &admissionFailure{res.Stage, unavailable}
				}
			}
		}
		return fail()
	}
	if len(res.Value) < 12 || len(res.Value) > 1024 {
		return fail()
	}
	if purpose == "cookie" {
		s.desc.Cookie = res.Value
	}
	return s.desc, res.Value, nil
}
