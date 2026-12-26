package pipe

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"personal-agent/platform/wire"
)

func TestReadUntilDoesNotConsumeOrInvalidateLane(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		link := NewLink("alice", "test-node", 1)
		defer link.Stop()
		lane, err := link.Open("desk", &wire.Frame{Kind: wire.Kind_OPEN})
		if err != nil {
			t.Fatal(err)
		}
		flush := time.NewTimer(time.Millisecond)
		defer flush.Stop()
		if _, _, err := lane.ReadUntil(ctx, flush.C); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("expected wake without frame", err)
		}
		flush.Reset(time.Second)
		want := &wire.Frame{Id: lane.id, Kind: wire.Kind_DATA, Payload: []byte("ok")}
		if err := link.receiveAt(want, 12); err != nil {
			t.Fatal(err)
		}
		got, at, err := lane.ReadUntil(ctx, flush.C)
		if got != want || at != 12 || err != nil {
			t.Fatal("frame lost after flush", err)
		}
		cancel()
		if _, _, err := lane.ReadUntil(ctx, flush.C); !errors.Is(err, context.Canceled) {
			t.Fatal("stream cancellation ignored", err)
		}
	})
}
