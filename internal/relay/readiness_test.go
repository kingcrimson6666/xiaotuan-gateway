package relay

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"personal-agent/platform/internal/access"
)

type checkingDirectory struct {
	access.Directory
	err   error
	block bool
}

func (p *checkingDirectory) PingContext(ctx context.Context) error {
	if p.block {
		<-ctx.Done()
		return ctx.Err()
	}
	return p.err
}

func TestReadinessFailsClosedWithoutDependencyDetail(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := &checkingDirectory{err: errors.New("private database detail")}
		s := New(d, access.Verifier{})
		check := func(want int) {
			w := httptest.NewRecorder()
			s.Ready(w, httptest.NewRequest("GET", "/readyz", nil))
			if w.Code != want || strings.Contains(w.Body.String(), "private") {
				t.Fatalf("probe %d %s", w.Code, w.Body.String())
			}
		}
		check(503)
		d.err = nil
		check(200)
		d.block = true
		start := time.Now()
		check(503)
		if time.Since(start) > time.Second {
			t.Fatal("dependency timeout unbounded")
		}
		d.block = false
		for range cap(s.probes) {
			s.probes <- struct{}{}
		}
		check(503)
		<-s.probes
		check(200)
	})
}

func TestLimiterHardCapExpiryAndControlIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := New(nil, access.Verifier{})
		const k = "device/account/desk"
		if !s.limits.allow(k, 1, 1) || s.limits.allow(k, 1, 1) {
			t.Fatal("token bucket")
		}
		if !s.controlLimits.allow(k, 1, 1) {
			t.Fatal("control budget starved")
		}
		s.limits.active.Store(100000)
		if s.limits.allow("other", 1, 1) || s.limits.active.Load() != 100000 {
			t.Fatal("cap bypass")
		}
		time.Sleep(2 * time.Second)
		if !s.limits.allow(k, 1, 1) {
			t.Fatal("existing key starved")
		}
		time.Sleep(3 * time.Minute)
		if !s.limits.allow(k, 1, 1) || s.limits.active.Load() != 100000 {
			t.Fatal("stale key not reclaimed")
		}
	})
}
