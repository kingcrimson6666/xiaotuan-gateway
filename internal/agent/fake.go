package agent

import (
	"context"
	"encoding/json"
	"errors"
	"personal-agent/platform/internal/routes"
	"personal-agent/platform/wire"
	"sync"
	"time"
)

// Echo simulates a computer in transport tests only. It never contacts Hermes.
type Echo struct {
	Account string
	Calls   func(*wire.Frame)
}

func (e Echo) Call(ctx context.Context, f *wire.Frame) (int, []byte) {
	if e.Calls != nil {
		e.Calls(f)
	}
	if f.Path == "/v1/requests" {
		return 200, f.Payload
	}
	data, _ := json.Marshal(map[string]string{"account": e.Account, "device": f.Device, "path": f.Path})
	return 200, data
}
func (e Echo) Open(ctx context.Context, f *wire.Frame) (Channel, error) {
	return &echoChannel{events: f.Path != routes.Native, buf: make(chan []byte, 4), done: make(chan struct{})}, nil
}

type echoChannel struct {
	events bool
	buf    chan []byte
	once   sync.Once
	done   chan struct{}
}

func (c *echoChannel) Read(ctx context.Context) ([]byte, error) {
	if c.events {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(30 * time.Millisecond):
			return []byte(`{"cursor":1,"events":[]}`), nil
		}
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.done:
		return nil, errors.New("closed")
	case value := <-c.buf:
		return value, nil
	}
}
func (c *echoChannel) Write(ctx context.Context, data []byte) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return errors.New("closed")
	case c.buf <- data:
		return nil
	}
}
func (c *echoChannel) Close() { c.once.Do(func() { close(c.done) }) }
