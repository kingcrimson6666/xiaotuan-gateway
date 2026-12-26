package pipe

import (
	"context"
	"errors"
	"testing"

	"personal-agent/platform/wire"
)

func TestCancelledBeforeAdmissionNeverQueuesAWrite(t *testing.T) {
	l := NewLink("one", "host", 1)
	defer l.Stop()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := l.Call(ctx, "desk", &wire.Frame{Method: "POST"}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if l.Active() != 0 || len(l.queue.items) != 0 {
		t.Fatal("cancelled work was sent")
	}
}
