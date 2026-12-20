package pipe

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"personal-agent/platform/wire"
)

func TestReplacementFencesOldStream(t *testing.T) {
	reg := NewRegistry()
	first := NewLink("a", "one", 1)
	next := NewLink("a", "one", 1)
	reg.Put(first)
	lane, err := first.Open("d", &wire.Frame{Kind: wire.Kind_OPEN})
	if err != nil {
		t.Fatal(err)
	}
	reg.Put(next)
	reg.Remove(first)
	if reg.Get("a") != next || reg.Count() != 1 || first.Active() != 0 {
		t.Fatal("old exit damaged new link")
	}
	ctx, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	if _, err = lane.Read(ctx); !errors.Is(err, ErrOffline) {
		t.Fatal(err)
	}
	if _, err = first.Open("d", &wire.Frame{}); !errors.Is(err, ErrOffline) {
		t.Fatal(err)
	}
	reg.Remove(next)
	if reg.Count() != 0 {
		t.Fatal(reg.Count())
	}
}
func TestResponseMultiplex(t *testing.T) {
	l := NewLink("a", "x", 1)
	defer l.Stop()
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	var wg sync.WaitGroup
	for i := range 48 {
		wg.Go(func() {
			r, err := l.Call(ctx, "device", &wire.Frame{Payload: []byte{byte(i)}})
			if err != nil || len(r.Payload) != 1 || r.Payload[0] != byte(i) {
				t.Errorf("mismatched %v", err)
			}
		})
	}
	reqs := make([]*wire.Frame, 48)
	for i := range reqs {
		f, err := l.queue.Pop(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		reqs[i] = f
	}
	for i := len(reqs) - 1; i >= 0; i-- {
		f := reqs[i]
		if err := l.receive(&wire.Frame{Kind: wire.Kind_REPLY, Id: f.Id, Status: 200, Payload: f.Payload}); err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()
	if l.Active() != 0 {
		t.Fatal("leak")
	}
}
func TestSlowConsumerIsolationAndByteBudget(t *testing.T) {
	l := NewLink("a", "x", 1)
	defer l.Stop()
	slow, _ := l.Open("d", &wire.Frame{Kind: wire.Kind_OPEN})
	fast, _ := l.Open("q", &wire.Frame{Kind: wire.Kind_OPEN})
	for range 33 {
		_ = l.receive(&wire.Frame{Id: slow.id, Kind: wire.Kind_DATA})
	}
	if l.Active() != 1 || slow.Write(nil) == nil {
		t.Fatal("slow lane not isolated")
	}
	if err := l.receive(&wire.Frame{Id: fast.id, Kind: wire.Kind_DATA, Payload: []byte("ready")}); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	if r, err := fast.Read(ctx); err != nil || string(r.Payload) != "ready" {
		t.Fatal(err)
	}
	q := NewQueue(3, 100)
	if q.Try(&wire.Frame{Payload: make([]byte, 110)}) || !q.Try(&wire.Frame{}) || q.Try(&wire.Frame{}) {
		t.Fatal("unbounded queue")
	}
	_, _ = q.Pop(ctx, nil)
	if q.used.Load() != 0 {
		t.Fatal("budget leak")
	}
}
func TestCancellationDropsLateReply(t *testing.T) {
	l := NewLink("a", "x", 1)
	defer l.Stop()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := l.Call(ctx, "dev", &wire.Frame{})
	if !errors.Is(err, context.Canceled) || l.Active() != 0 {
		t.Fatal(err)
	}
	_ = l.receive(&wire.Frame{Kind: wire.Kind_REPLY, Id: 1})
	if l.Active() != 0 {
		t.Fatal("late reply resurrected lane")
	}
}
func BenchmarkRegistryRead(b *testing.B) {
	reg := NewRegistry()
	reg.Put(NewLink("a", "x", 1))
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if reg.Get("a") == nil {
				b.Fatal("missing")
			}
		}
	})
}
