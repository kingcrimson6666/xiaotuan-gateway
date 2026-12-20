package relay_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"github.com/coder/websocket"
	"personal-agent/platform/internal/agent"
	"personal-agent/platform/internal/pipe"
	"personal-agent/platform/internal/relay"
	"testing"
	"time"
)

func TestNegotiatedBatchUsesTimerAndLegacyClientIsUnchanged(t *testing.T) {
	e := start(t)
	e.attach(t, "one", agent.Echo{})
	for _, batched := range []bool{true, false} {
		protocols := "hermes-gateway-v1"
		if batched {
			protocols += "," + relay.BatchProtocol
		}
		c, err := e.dial(t, e.token(t, "one", "desk"), "/api/ws", protocols)
		if err != nil {
			t.Fatal(err)
		}
		if (c.Subprotocol() == relay.BatchProtocol) != batched {
			t.Fatal("negotiation failed")
		}
		ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
		delta := func(i int) []byte {
			return []byte(fmt.Sprintf(`{"jsonrpc":"2.0","method":"event","params":{"type":"message.delta","seq":%d,"session_id":"alpha","payload":{"text":"好","turn_id":"one","segment":0,"offset":%d}}}`, i, i-1))
		}
		send := func(i int) {
			if err := c.Write(ctx, websocket.MessageText, delta(i)); err != nil {
				t.Fatal(err)
			}
		}
		read := func(want int) {
			typ, data, err := c.Read(ctx)
			if err != nil || typ != websocket.MessageText || !bytes.Equal(data, delta(want)) {
				t.Fatal("unexpected text", err)
			}
		}
		send(1)
		read(1)
		send(2)
		send(3)
		if batched {
			typ, data, err := c.Read(ctx)
			if err != nil {
				t.Fatal(err)
			}
			// A machine pause longer than the timer may legally yield two raw frames.
			if typ == websocket.MessageText {
				if !bytes.Equal(data, delta(2)) {
					t.Fatal("missing delta")
				}
				read(3)
			} else {
				for _, n := range []int{2, 3} {
					if len(data) < 4 {
						t.Fatal("no header")
					}
					size := int(binary.BigEndian.Uint32(data))
					data = data[4:]
					if size > len(data) || !bytes.Equal(data[:size], delta(n)) {
						t.Fatal("changed content")
					}
					data = data[size:]
				}
				if len(data) != 0 {
					t.Fatal("trailing bytes")
				}
			}
		} else {
			read(2)
			read(3)
		}
		send(4)
		read(4) // no next frame: timer must send it anyway
		stop()
		c.CloseNow()
	}
	waitFor(t, func() bool { return e.service.Stats.Devices.Load() == 0 })
	if e.service.Stats.Frames.Load() != 8 {
		t.Fatal("bad frame count")
	}

	for _, h := range []*pipe.Latency{&e.service.Stats.Up, &e.service.Stats.Down} {
		_, bins, ns := h.Snapshot()
		var total uint64
		for _, n := range bins {
			total += n
		}
		// A same-tick send can legitimately take 0 ns on a coarse platform clock.
		// Exact sums and boundary rounding are checked with deterministic stamps.
		if total != 8 {
			t.Fatalf("lost logical fragment timestamps: %d frames, %d ns", total, ns)
		}
	}
}
