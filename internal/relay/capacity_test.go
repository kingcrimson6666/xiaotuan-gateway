package relay_test

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"personal-agent/platform/internal/agent"
	"personal-agent/platform/internal/pipe"
	"personal-agent/platform/wire"
)

// Occupy exactly the admission slots, not thousands of network connections.
// This checks the configured boundary, not host capacity.
func TestIndependentAdmissionWindowsRecover(t *testing.T) {
	e := start(t)
	c, _ := e.attach(t, "one", agent.Echo{Account: "one"})
	key := e.token(t, "one", "desk")
	slots, streams := e.service.Slots, e.service.Streams
	if cap(slots) != 4096 || cap(streams) != 16384 {
		t.Fatal("update the published slot budgets")
	}
	for range cap(slots) {
		slots <- struct{}{}
	}
	e.call(t, key, "GET", "/v1/assistant", "", 429)
	e.call(t, key, "GET", "/healthz", "", 200)
	if e.service.Stats.Commands.Load() != 0 {
		t.Fatal("an unadmitted HTTP command was forwarded")
	}
	const proto = "hermes-gateway-v1"
	const path = "/api/ws"
	socket, err := e.dial(t, key, path, proto)
	if err != nil {
		t.Fatal("HTTP pressure blocked the stream", err)
	}
	socket.CloseNow()
	waitFor(t, func() bool { return len(streams) == 0 })
	for range cap(slots) {
		<-slots
	}
	for range cap(streams) {
		streams <- struct{}{}
	}
	e.call(t, key, "GET", "/v1/assistant", "", 200)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	denied, rsp, err := websocket.Dial(ctx, "wss"+strings.TrimPrefix(e.http.URL, "https")+path,
		&websocket.DialOptions{HTTPClient: e.tlsClient, Subprotocols: []string{proto},
			HTTPHeader: http.Header{"Authorization": {"Bearer " + key}}})
	if denied != nil {
		denied.CloseNow()
	}
	if err == nil || rsp == nil || rsp.StatusCode != 429 || e.service.Stats.Rejected.Load() != 2 {
		t.Fatal("expected explicit overload and exactly two rejections")
	}
	for range cap(streams) {
		<-streams
	}
	rejoined, err := e.dial(t, key, path, proto)
	if err != nil {
		t.Fatal("released stream was not reusable", err)
	}
	rejoined.CloseNow()
	waitFor(t, func() bool { return len(streams) == 0 && len(slots) == 0 && e.service.Stats.Devices.Load() == 0 })
	if c.Sessions.Load() != 1 || e.service.Stats.Commands.Load() != 1 || e.service.Stats.Responses.Load() != 1 {
		t.Fatal("incorrect recovery or dispatch count")
	}
}

func TestComputerWindowBoundAndReuse(t *testing.T) {
	budget := pipe.NewBudget(16<<20, nil)
	link := pipe.NewLimitedLink("one", "pc-one", 1, budget)
	defer link.Stop()
	open := func() (*pipe.Lane, error) {
		return link.Open("desk", &wire.Frame{Kind: wire.Kind_OPEN, Method: "WS", Path: "/api/ws"})
	}
	var last *pipe.Lane
	for range 96 {
		var err error
		last, err = open()
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err := open(); !errors.Is(err, pipe.ErrBusy) || link.Active() != 96 {
		t.Fatal("computer window exceeded")
	}
	last.Close()
	if _, err := open(); err != nil || link.Active() != 96 {
		t.Fatal("released lane was not reusable", err)
	}
	link.Stop()
	if used, _, _ := budget.Snapshot(); used != 0 || link.Active() != 0 {
		t.Fatal("window cleanup leaked budget")
	}
}
