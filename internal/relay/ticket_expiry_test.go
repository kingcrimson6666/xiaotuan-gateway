package relay

import (
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"personal-agent/platform/internal/access"
)

func TestTicketSweepCapacityAndReplay(t *testing.T) {
	s := New(nil, access.Verifier{})
	owner := access.Person{Account: "a", Device: "desk", Expires: time.Now().Add(time.Minute)}
	first, ok := s.issue(owner, "native-http")
	if !ok {
		t.Fatal("first issue failed")
	}
	for i := 1; i < maxTickets; i++ {
		if _, ok = s.issue(owner, "native-http"); !ok {
			t.Fatalf("issue failed at %d", i)
		}
	}
	if _, ok = s.issue(owner, "native-http"); ok {
		t.Fatal("admitted over limit")
	}
	stale := s.tickets[first]
	stale.expires = time.Now().Add(-time.Second)
	s.tickets[first] = stale
	s.nextTicketExpiry = stale.expires
	next, ok := s.issue(owner, "native-http")
	if !ok || len(s.tickets) != maxTickets || s.nextTicketExpiry.IsZero() {
		t.Fatal("expired capacity not reclaimed")
	}
	r := httptest.NewRequest("GET", "https://example.test/api/status", nil)
	authenticate := func(key string) error {
		r.Header.Set("X-Hermes-Gateway-Ticket", key)
		_, err := s.authenticate(r)
		return err
	}
	if !errors.Is(authenticate(first), access.ErrDenied) {
		t.Fatal("expired ticket accepted")
	}
	if authenticate(next) != nil || !errors.Is(authenticate(next), access.ErrDenied) {
		t.Fatal("not single use")
	}
	s.disconnect("a", "desk")
	if len(s.tickets) != 0 {
		t.Fatal("revocation did not purge tickets")
	}
}

func TestTicketSweepIsOnlyAnOptimization(t *testing.T) {
	s := New(nil, access.Verifier{})
	now := time.Now()
	p := access.Person{Account: "a", Device: "desk", Expires: now.Add(time.Minute)}
	s.tickets["boundary"] = ticket{p, "native-http", now}
	s.tickets["later"] = ticket{p, "native-http", now.Add(time.Second)}
	s.sweepTickets(now)
	if len(s.tickets) != 1 || !s.nextTicketExpiry.Equal(now.Add(time.Second)) {
		t.Fatal("wrong expiration boundary")
	}
	// A stale sweep hint must never authorize an expired ticket.
	s.nextTicketExpiry = now.Add(time.Hour)
	s.tickets["expired"] = ticket{p, "native-http", now.Add(-time.Minute)}
	r := httptest.NewRequest("GET", "https://example.test/api/status", nil)
	r.Header.Set("X-Hermes-Gateway-Ticket", "expired")
	if _, err := s.authenticate(r); !errors.Is(err, access.ErrDenied) {
		t.Fatal("expiry depends on sweep")
	}
}
