package pipe

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCircuitSingleRecoveryAndFencing(t *testing.T) {
	var c Circuit
	now := time.Now()
	old, _ := c.Begin(now)
	for i := 1; i <= failureThreshold; i++ {
		a, wait := c.Begin(now)
		if wait != 0 || a.Probe() {
			t.Fatal("opened prematurely")
		}
		if (a.Finish(Failed, now) == Opened) != (i == failureThreshold) {
			t.Fatal("failure threshold")
		}
		if a.Finish(Failed, now) != Unchanged {
			t.Fatal("duplicate observation")
		}
	}
	if old.Finish(Healthy, now) != Unchanged {
		t.Fatal("late success closed a newer generation")
	}
	if _, wait := c.Begin(now); wait != firstBackoff {
		t.Fatal("missing cooldown", wait)
	}
	now = now.Add(firstBackoff)
	var wg sync.WaitGroup
	var admitted atomic.Int32
	probes := make(chan Attempt, 64)
	for range 64 {
		wg.Go(func() {
			if a, wait := c.Begin(now); wait == 0 {
				admitted.Add(1)
				probes <- a
			}
		})
	}
	wg.Wait()
	if admitted.Load() != 1 {
		t.Fatal("concurrent probes", admitted.Load())
	}
	p := <-probes
	if !p.Probe() || p.Finish(Neutral, now) != Unchanged {
		t.Fatal("cancelled probe")
	}
	for _, want := range []time.Duration{4, 8, 16, 30, 30} {
		p, wait := c.Begin(now)
		if !p.Probe() || wait != 0 || p.Finish(Failed, now) != Opened {
			t.Fatal("lost probe")
		}
		if _, wait = c.Begin(now); wait != want*time.Second {
			t.Fatal("backoff", wait)
		}
		now = now.Add(wait)
	}
	next, wait := c.Begin(now)
	if wait != 0 || !next.Probe() || next.Finish(Healthy, now) != Recovered {
		t.Fatal("not restored")
	}
	for range 2 {
		a, wait := c.Begin(now)
		if wait != 0 || a.Probe() || a.Finish(Failed, now) != Unchanged {
			t.Fatal("counter not reset")
		}
	}
}

func TestCircuitOnlyCountsConsecutiveBackendErrors(t *testing.T) {
	var c Circuit
	now := time.Now()
	for range 5 {
		for _, result := range []Outcome{Failed, Failed, Neutral, Failed, Healthy} {
			a, d := c.Begin(now)
			if d != 0 || a.Finish(result, now) != Unchanged {
				t.Fatal("spurious trip")
			}
		}
	}
}
