package pipe

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"personal-agent/platform/wire"
)

type recordedStream struct {
	ctx  context.Context
	sent chan time.Time
	pong chan struct{}
}

func (q *recordedStream) Context() context.Context { return q.ctx }
func (q *recordedStream) Send(f *wire.Frame) error {
	if f.Kind == wire.Kind_PING {
		q.sent <- time.Now()
		q.pong <- struct{}{}
	}
	return nil
}
func (q *recordedStream) Recv() (*wire.Frame, error) {
	select {
	case <-q.ctx.Done():
		return nil, q.ctx.Err()
	case <-q.pong:
		return &wire.Frame{Kind: wire.Kind_PONG}, nil
	}
}

func TestCohortPingDoesNotShiftOwnerDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		stream := &recordedStream{ctx: ctx, sent: make(chan time.Time, 8), pong: make(chan struct{}, 8)}
		link := NewLink("a", "pc", 1)
		defer link.Stop()
		var checks []time.Time
		const period = 4 * time.Second
		started := time.Now()
		err := link.Serve(stream, period, func(context.Context) bool {
			checks = append(checks, time.Now())
			time.Sleep(8 * time.Millisecond)
			return len(checks) < 4
		})
		if !errors.Is(err, ErrOffline) || len(checks) != 4 || len(stream.sent) != 3 {
			t.Fatal(err, len(checks), len(stream.sent))
		}
		if delay := checks[0].Sub(started); delay <= 0 || delay > period {
			t.Fatal("first deadline", delay)
		}
		for i, stamp := range checks {
			if i > 0 && stamp.Sub(checks[i-1]) != period {
				t.Fatal("shifted checks", checks)
			}
			if i < 3 {
				delay := (<-stream.sent).Sub(stamp)
				if delay < 8*time.Millisecond || delay >= 58*time.Millisecond {
					t.Fatal("shifted ping", delay)
				}
			}
		}
	})
}

func TestFailureOnFirstOwnerCheckNeverSendsPing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		stream := &quietStream{ctx: ctx}
		link := NewLink("a", "pc", 1)
		defer link.Stop()
		err := link.Serve(stream, 4*time.Second, func(context.Context) bool { return false })
		if !errors.Is(err, ErrOffline) || stream.sent.Load() != 0 {
			t.Fatal("unexpected activity after refusal", err)
		}
	})
}
