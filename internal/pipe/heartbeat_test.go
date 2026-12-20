package pipe

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"personal-agent/platform/wire"
)

type quietStream struct {
	ctx  context.Context
	sent atomic.Int64
}

func (q *quietStream) Context() context.Context   { return q.ctx }
func (q *quietStream) Recv() (*wire.Frame, error) { <-q.ctx.Done(); return nil, q.ctx.Err() }
func (q *quietStream) Send(f *wire.Frame) error {
	if f.Kind == wire.Kind_PING {
		q.sent.Add(1)
	}
	return nil
}
func TestMissingHeartbeatReleasesAllWaiters(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	stream := &quietStream{ctx: ctx}
	shared := NewBudget(1<<20, nil)
	link := NewLimitedLink("a", "pc", 1, shared)
	lane, err := link.Open("d", &wire.Frame{Kind: wire.Kind_OPEN})
	if err != nil {
		t.Fatal(err)
	}
	if err = link.Serve(stream, 20*time.Millisecond, func(context.Context) bool { return true }); !errors.Is(err, ErrOffline) {
		t.Fatal(err)
	}
	if stream.sent.Load() < 1 || link.Active() != 0 {
		t.Fatal("heartbeat not enforced")
	}
	if _, err = lane.Read(ctx); !errors.Is(err, ErrOffline) {
		t.Fatal(err)
	}
	if used, _, _ := shared.Snapshot(); used != 0 {
		t.Fatal("queue leaked", used)
	}
}
func TestProtocolViolationCannotEnterReplies(t *testing.T) {
	link := NewLink("a", "pc", 2)
	defer link.Stop()
	for _, f := range []*wire.Frame{{Kind: wire.Kind_CALL, Id: 1}, {Kind: wire.Kind_DATA, Id: 0}, {Kind: wire.Kind_REPLY, Id: 1, Payload: make([]byte, MaxPayload+1)}} {
		if err := link.receive(f); !errors.Is(err, ErrProtocol) {
			t.Fatal(err)
		}
	}
}
