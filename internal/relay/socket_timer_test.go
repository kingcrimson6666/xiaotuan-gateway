package relay

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

func TestSocketWatchdogOnlyStopsAnOutstandingWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		var w socketWatchdog
		for range 100 {
			w.arm(5*time.Second, stop)
			time.Sleep(4 * time.Second)
			if !w.disarm() {
				t.Fatal("write deadline fired early")
			}
			time.Sleep(2 * time.Second)
			if ctx.Err() != nil {
				t.Fatal("a stale callback stopped the next write")
			}
		}
		w.arm(5*time.Second, stop)
		time.Sleep(5 * time.Second)
		synctest.Wait()
		if w.disarm() || ctx.Err() != context.Canceled {
			t.Fatal("timed out stream not cancelled")
		}
	})
}

func TestStreamHeartbeatProbesReadersAfterData(t *testing.T) {
	for phase := range idlePingTicks {
		h := streamHeartbeat{idle: phase}
		for i := 1; i <= idlePingTicks-phase; i++ {
			if got := h.due(); got != (i == idlePingTicks-phase) {
				t.Fatalf("initial idle phase=%d tick=%d due=%v", phase, i, got)
			}
		}
		for range 10 {
			h.sent.Store(true)
			h.sent.Store(true)
			if !h.due() {
				t.Fatal("data sent but transport not checked")
			}
		}
		if h.due() || h.due() || !h.due() {
			t.Fatal("idle ping cadence should resume after traffic")
		}
		if h.due() {
			t.Fatal("extra idle ping")
		}
		h.sent.Store(true)
		if !h.due() {
			t.Fatal("an idle connection started sending without a probe")
		}
	}
}

func BenchmarkSocketWatchdog(b *testing.B) {
	ctx, stop := context.WithCancel(b.Context())
	defer stop()
	b.Run("per-packet", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			c, done := context.WithTimeout(ctx, 5*time.Second)
			_ = c.Done()
			done()
		}
	})
	b.Run("per-socket", func(b *testing.B) {
		b.ReportAllocs()
		var w socketWatchdog
		for b.Loop() {
			w.arm(5*time.Second, stop)
			if !w.disarm() {
				b.Fatal("timeout")
			}
		}
	})
}
