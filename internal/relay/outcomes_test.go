package relay

import (
	"context"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"personal-agent/platform/internal/access"
	"personal-agent/platform/internal/pipe"
)

func TestUpstreamOutcomesAndGauges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := New(nil, access.Verifier{})
		l := pipe.NewLink("one", "pc-one", 1)
		s.Registry.Put(l)
		w := httptest.NewRecorder()
		issue := func(want bool) pipe.Attempt {
			attempt, ok := s.admitUpstream(w, "/v1/assistant", l)
			if ok != want {
				t.Fatalf("admission %v want %v", ok, want)
			}
			return attempt
		}
		measure := func(active, probing int) {
			x, y := s.Registry.CircuitCounts()
			if x != active || y != probing {
				t.Fatalf("circuits %d,%d want %d,%d", x, y, active, probing)
			}
		}
		expires := time.Now().Add(time.Hour)
		dead, cancel := context.WithCancel(t.Context())
		cancel()
		for range 6 {
			for _, tc := range []struct {
				ctx  context.Context
				exp  time.Time
				code int32
				err  error
			}{
				{dead, expires, 503, nil},
				{t.Context(), time.Now(), 504, context.DeadlineExceeded},
				{t.Context(), expires, 0, pipe.ErrBusy},
				{t.Context(), expires, 429, nil},
				{t.Context(), expires, 403, nil},
			} {
				a := issue(true)
				s.finishUpstream(&a, tc.ctx, tc.exp, tc.code, tc.err)
			}
		}
		trip := func() {
			for range 4 {
				a := issue(true)
				s.finishUpstream(&a, t.Context(), expires, 0, context.DeadlineExceeded)
			}
			issue(false)
			measure(1, 0)
		}
		trip()
		time.Sleep(2 * time.Second)
		a := issue(true)
		measure(1, 1)
		issue(false)
		s.finishUpstream(&a, t.Context(), expires, 200, nil)
		measure(0, 0)
		if s.Stats.CircuitProbes.Load() != 1 || s.Stats.CircuitRecovered.Load() != 1 {
			t.Fatal("incomplete recovery metrics")
		}
		trip()
		s.Registry.Put(pipe.NewLink("one", "pc-one", 1))
		measure(0, 0)
	})
}

func TestSocketIndexReclaimsOnlyItsOwnEntries(t *testing.T) {
	s := New(nil, access.Verifier{})
	add := func(name, device string) *socket {
		return s.track(t.Context(), access.Person{Account: name, Device: device, Expires: time.Now().Add(time.Hour)})
	}
	a, b, c := add("first", "phone"), add("first", "desk"), add("second", "phone")
	s.disconnect("first", "phone")
	if a.ctx.Err() == nil || b.ctx.Err() != nil || c.ctx.Err() != nil {
		t.Fatal("overbroad cancellation")
	}
	s.release(a)
	s.release(b)
	if len(s.sockets) != 1 || len(s.sockets["second"]) != 1 {
		t.Fatal("stale index entry")
	}
	s.CloseStreams()
	if c.ctx.Err() == nil || add("second", "phone") != nil {
		t.Fatal("shutdown allowed a new stream")
	}
	s.release(c)
	if len(s.sockets) != 0 {
		t.Fatal("leaked tenant index")
	}
}
