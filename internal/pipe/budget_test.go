package pipe

import (
	"personal-agent/platform/wire"
	"sync"
	"testing"
)

func TestSharedQueueBudgetAndRecovery(t *testing.T) {
	shared := NewBudget(2048, nil)
	a, b := NewLimitedLink("a", "pc", 1, shared), NewLimitedLink("b", "pc2", 1, shared)
	f := func() *wire.Frame { return &wire.Frame{Kind: wire.Kind_OPEN, Payload: make([]byte, 1100)} }
	if _, err := a.Open("one", f()); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Open("two", f()); err != ErrBusy {
		t.Fatal("expected aggregate limit", err)
	}
	a.Stop()
	if _, err := b.Open("two", f()); err != nil {
		t.Fatal("no recovery", err)
	}
	b.Stop()
	used, high, denied := shared.Snapshot()
	if used != 0 || high > 2048 || denied != 1 {
		t.Fatal(used, high, denied)
	}
}
func TestBudgetNoLeakDuringConcurrentDiscard(t *testing.T) {
	for range 40 {
		b := NewBudget(2048, nil)
		q := WithBudget(12, 2048, b)
		var wg sync.WaitGroup
		for range 3 {
			wg.Go(func() {
				for range 30 {
					q.Try(&wire.Frame{Payload: []byte("fixture")})
				}
			})
		}
		wg.Go(func() { q.Discard() })
		wg.Wait()
		if used, peak, _ := b.Snapshot(); used != 0 || peak > 2048 || q.Try(&wire.Frame{}) {
			t.Fatal("unaccounted memory", used, peak)
		}
	}
}
