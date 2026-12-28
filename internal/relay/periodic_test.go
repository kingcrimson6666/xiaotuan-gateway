package relay

import (
	"sync/atomic"
	"testing"
	"time"
)

func TestPeriodicStopDuringCheck(t *testing.T) {
	var calls atomic.Int32
	started, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	p := phasedCheck(time.Millisecond, 0, func() bool {
		if calls.Add(1) == 1 {
			close(started)
			<-release
			close(finished)
		}
		return true
	})
	defer p.close()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("not scheduled")
	}
	time.Sleep(10 * time.Millisecond)
	p.close()
	close(release)
	<-finished
	time.Sleep(10 * time.Millisecond)
	if calls.Load() != 1 {
		t.Fatal("concurrent or resumed check", calls.Load())
	}
}
func TestPeriodicFailureStops(t *testing.T) {
	var calls atomic.Int32
	failed := make(chan struct{})
	p := phasedCheck(time.Millisecond, 0, func() bool {
		n := calls.Add(1)
		if n == 3 {
			close(failed)
		}
		return n < 3
	})
	defer p.close()
	select {
	case <-failed:
	case <-time.After(2 * time.Second):
		t.Fatal("checks stalled")
	}
	time.Sleep(10 * time.Millisecond)
	if calls.Load() != 3 {
		t.Fatal("repeated after failure")
	}
}
