package access

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestJWTBoundary(t *testing.T) {
	pub, key, _ := ed25519.GenerateKey(rand.Reader)
	v := Verifier{"https://lab", "platform", pub}
	p := Person{"owner", "desk", 1, time.Now().Add(time.Minute)}
	signed, _ := v.SignAt(key, p, time.Now().Add(-5*time.Second))
	if checked, err := v.Verify(signed); err != nil || checked.Device != "desk" {
		t.Fatal(err)
	}
	other, _, _ := ed25519.GenerateKey(rand.Reader)
	for _, bad := range []Verifier{{"evil", v.Audience, pub}, {v.Issuer, "wrong", pub}, {v.Issuer, v.Audience, other}} {
		if _, err := bad.Verify(signed); !errors.Is(err, ErrDenied) {
			t.Fatal("untrusted issuer, audience or key accepted")
		}
	}
	for _, expiry := range []time.Time{time.Now().Add(-time.Second), time.Now().Add(time.Hour)} {
		p.Expires = expiry
		raw, _ := v.Sign(key, p)
		if _, err := v.Verify(raw); err == nil {
			t.Fatal("bad lifetime")
		}
	}
	for _, raw := range []string{"", signed + "x", strings.Repeat("X", 4200)} {
		if _, err := v.Verify(raw); err == nil {
			t.Fatal("bad token")
		}
	}
}

// Dedicated transient database only. No production schema is ever dropped.
func TestMySQLPairing(t *testing.T) {
	dsn := os.Getenv("AG_TEST_DSN")
	if dsn == "" {
		t.Skip("set AG_TEST_DSN to a fresh ag_test database")
	}
	if !strings.HasSuffix(dsn, "/ag_test") {
		t.Fatal("expected temporary ag_test")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	db, err := Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = db.Init(ctx); err != nil {
		t.Fatal(err)
	}
	var version string
	if err = db.db.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("MySQL %s", version)
	tag := "a" + strings.ToLower(strings.ReplaceAll(Secret()[:12], "_", "x")) + "x"
	a := Person{tag, "desk", 1, time.Now().Add(time.Hour)}
	b := Person{tag + "b", "desk", 1, a.Expires}
	a2 := a
	a2.Device = "phone"
	for _, p := range []Person{a, b, a2} {
		if err = db.Enroll(ctx, p.Account, p.Device); err != nil {
			t.Fatal(err)
		}
		if err = db.Check(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	x := tag + "-cloud"
	issue := func(p Person, id string) string {
		code, e := db.Issue(ctx, p.Account, id, time.Minute)
		if e != nil {
			t.Fatal(e)
		}
		return code
	}
	ca, cb := issue(a, x), issue(b, x)
	if _, err = db.Pair(ctx, b, ca); !errors.Is(err, ErrConflict) {
		t.Fatal("wrong account")
	}
	var winners atomic.Int32
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Go(func() {
			p, code := a, ca
			if i%2 == 1 {
				p, code = b, cb
			}
			if _, e := db.Pair(ctx, p, code); e == nil {
				winners.Add(1)
			} else if !errors.Is(e, ErrConflict) {
				t.Errorf("unexpected %v", e)
			}
		})
	}
	wg.Wait()
	if winners.Load() != 1 {
		t.Fatalf("winners %d", winners.Load())
	}
	bound, err := db.Owner(ctx, x)
	if err != nil {
		t.Fatal(err)
	}
	owner, code := a, ca
	if bound.Account == b.Account {
		owner, code = b, cb
	}
	bad := bound
	bad.Generation++
	obsolete := owner
	obsolete.Epoch++
	gone := owner
	gone.Expires = time.Now().Add(-time.Second)
	if got, ok, e := db.RouteFor(ctx, owner); e != nil || !ok || got != bound {
		t.Fatal("bound route", e)
	}
	for _, p := range []Person{obsolete, gone} {
		if _, ok, e := db.RouteFor(ctx, p); ok || !errors.Is(e, ErrDenied) {
			t.Fatal("stale admission", e)
		}
	}
	if !db.ConfirmOwner(ctx, bound) || db.ConfirmOwner(ctx, bad) {
		t.Fatal("owner generation")
	}
	if !db.Confirm(ctx, owner, bound, false) || db.Confirm(ctx, owner, bad, false) || db.Confirm(ctx, obsolete, bound, false) {
		t.Fatal("current binding")
	}
	// More than one full cohort. Mixed valid and stale claims for the same
	// device must not inherit each other's decisions.
	for i := range 137 {
		wg.Go(func() {
			p, q := owner, bound
			switch i % 5 {
			case 1:
				p = obsolete
			case 2:
				q = bad
			case 3:
				p = gone
			case 4:
				p.Device = "absent"
			}
			if db.Confirm(ctx, p, q, true) != (i%5 == 0) {
				t.Errorf("cohort member %d", i)
			}
		})
	}
	wg.Wait()
	groups, checks, failed := db.RecheckStats()
	if failed != 0 || groups >= checks || groups == 0 {
		t.Fatal("cohort stats", groups, checks, failed)
	}
	cancelled, cancelNow := context.WithCancel(ctx)
	cancelNow()
	if db.Confirm(cancelled, owner, bound, true) {
		t.Fatal("cancelled check")
	}
	if second, e := db.Pair(ctx, owner, issue(owner, tag+"-other")); e == nil {
		t.Fatal("second binding", second)
	}
	if err = db.Unbind(ctx, owner, bound.Generation+1); err == nil {
		t.Fatal("stale generation")
	}
	if err = db.Unbind(ctx, owner, bound.Generation); err != nil {
		t.Fatal(err)
	}
	if _, ok, e := db.RouteFor(ctx, owner); ok || e != nil {
		t.Fatal("unbound route", e)
	}
	if db.ConfirmOwner(ctx, bound) {
		t.Fatal("unbound socket owner")
	}
	if db.Confirm(ctx, owner, bound, true) || db.Confirm(ctx, owner, bound, false) {
		t.Fatal("stale permission after unbind")
	}
	if _, err = db.Pair(ctx, owner, code); err == nil {
		t.Fatal("replayed code")
	}
	expired := issue(a, x)
	if _, err = db.db.ExecContext(ctx, "UPDATE ag_codes SET expires=0 WHERE digest=?", Digest(expired)); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Pair(ctx, a, expired); err == nil {
		t.Fatal("expired code")
	}
	if err = db.Revoke(ctx, a, a.Device); err != nil {
		t.Fatal(err)
	}
	if _, ok, e := db.RouteFor(ctx, a); ok || !errors.Is(e, ErrDenied) {
		t.Fatal("revoked route", e)
	}
	if db.Check(ctx, a) == nil || db.Check(ctx, a2) != nil {
		t.Fatal("device revocation scope")
	}
	if _, err = db.Pair(ctx, a, issue(a, x)); !errors.Is(err, ErrDenied) {
		t.Fatal("revoked device")
	}
	// These two accounts recorded 1 foreign code, 11 race losers,
	// 1 second binding, 1 replay and 1 expired code. The rejected device
	// cannot create an audit row. No proposed target or code may survive.
	expected := map[string]int{"bind": 1, "unbind": 1, "revoke": 1, "pair_conflict": 15, "unbind_conflict": 1}
	rows, err := db.db.QueryContext(ctx, "SELECT action_name,target FROM ag_audit WHERE account IN (?,?)", a.Account, b.Account)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var action, target string
		if err := rows.Scan(&action, &target); err != nil {
			t.Fatal(err)
		}
		expected[action]--
		if strings.HasSuffix(action, "_conflict") && target != "" {
			t.Fatal("conflict details persisted")
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	for action, left := range expected {
		if left != 0 {
			t.Fatalf("unexpected %s audit count (delta %d)", action, left)
		}
	}
}

func TestStrictTokenTimeWindow(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	v := Verifier{"https://lab", "platform", pub}
	now := time.Now()
	for _, test := range []struct {
		name            string
		issued, expires time.Duration
		accepted        bool
	}{
		{"future", time.Minute, 2 * time.Minute, false},
		{"expired", -2 * time.Minute, -time.Minute, false},
		{"reversed", -time.Minute, -2 * time.Minute, false},
		{"over-limit", -time.Minute, 15 * time.Minute, false},
		{"valid", -time.Minute, time.Minute, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			p := Person{"owner", "desk", 1, now.Add(test.expires)}
			token, err := v.SignAt(key, p, now.Add(test.issued))
			if err != nil {
				t.Fatal(err)
			}
			_, err = v.Verify(token)
			if test.accepted && err != nil || !test.accepted && !errors.Is(err, ErrDenied) {
				t.Fatalf("expected accepted=%t, got %v", test.accepted, err)
			}
		})
	}
}
