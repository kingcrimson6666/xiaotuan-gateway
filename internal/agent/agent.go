// Package agent establishes the outbound computer connection. It never listens
// for remote commands on the computer and never accepts an arbitrary target URL.
package agent

import (
	"context"
	"crypto/tls"
	"errors"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"personal-agent/platform/internal/access"
	"personal-agent/platform/internal/pipe"
	"personal-agent/platform/internal/routes"
	"personal-agent/platform/wire"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
)

type Channel interface {
	Read(context.Context) ([]byte, error)
	Write(context.Context, []byte) error
	Close()
}
type Backend interface {
	Call(context.Context, *wire.Frame) (int, []byte)
	Open(context.Context, *wire.Frame) (Channel, error)
}
type Connector struct {
	Address, Instance, Account string
	TLS                        *tls.Config
	Backend                    Backend
	Ready                      atomic.Bool
	Sessions                   atomic.Uint64
}

func (c *Connector) Run(ctx context.Context) error {
	if !access.Name(c.Account) || !access.Instance(c.Instance) || c.Address == "" || c.TLS == nil || c.TLS.InsecureSkipVerify || len(c.TLS.Certificates) == 0 || c.Backend == nil {
		return errors.New("invalid connector configuration")
	}
	delay := 250 * time.Millisecond
	for ctx.Err() == nil {
		t := time.Now()
		_ = c.once(ctx)
		c.Ready.Store(false)
		if time.Since(t) > time.Minute {
			delay = 250 * time.Millisecond
		}
		wait := time.NewTimer(delay/2 + rand.N(delay/2))
		select {
		case <-ctx.Done():
			wait.Stop()
			return ctx.Err()
		case <-wait.C:
		}
		delay = min(20*time.Second, delay*2)
	}
	return ctx.Err()
}
func (c *Connector) once(parent context.Context) error {
	client, err := grpc.NewClient(c.Address, grpc.WithTransportCredentials(credentials.NewTLS(c.TLS)),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(pipe.MaxFrame), grpc.MaxCallSendMsgSize(pipe.MaxFrame)),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 40 * time.Second, Timeout: 10 * time.Second}))
	if err != nil {
		return err
	}
	defer client.Close()
	ctx, stop := context.WithCancel(parent)
	defer stop()
	deadline := time.AfterFunc(12*time.Second, stop)
	defer deadline.Stop()
	s, err := wire.NewTunnelClient(client).Connect(ctx)
	if err != nil {
		return err
	}
	if err = s.Send(&wire.Frame{Kind: wire.Kind_HELLO, Version: pipe.Version, Instance: c.Instance, Account: c.Account}); err != nil {
		return err
	}
	ready, err := s.Recv()
	if err != nil {
		return err
	}
	if ready.Kind != wire.Kind_READY || ready.Account != c.Account || ready.Instance != c.Instance || ready.Version != pipe.Version {
		return pipe.ErrProtocol
	}
	deadline.Stop()
	c.Ready.Store(true)
	c.Sessions.Add(1)
	return serve(ctx, stop, s, c.Backend)
}

type operation struct {
	ctx    context.Context
	cancel context.CancelFunc
	in     *pipe.Queue
}
type controller struct {
	budget  *pipe.Budget
	ctx     context.Context
	stop    context.CancelFunc
	backend Backend
	mu      sync.Mutex
	workers map[uint64]*operation
	out     *pipe.Queue
}

func serve(ctx context.Context, stop context.CancelFunc, s pipe.Stream, backend Backend) error {
	budget := pipe.NewBudget(16<<20, nil)
	session := &controller{ctx: ctx, stop: stop, backend: backend, budget: budget, workers: make(map[uint64]*operation), out: pipe.WithBudget(128, 8<<20, budget)}
	defer session.out.Discard()
	go func() { _ = session.out.WriteLoop(ctx, s.Send); stop() }()
	watchdog := time.AfterFunc(45*time.Second, stop)
	defer watchdog.Stop()
	for {
		f, err := s.Recv()
		if err != nil {
			return err
		}
		if f.Kind == wire.Kind_PING {
			watchdog.Reset(45 * time.Second)
			session.send(&wire.Frame{Kind: wire.Kind_PONG})
			continue
		}
		if f.Id == 0 {
			return pipe.ErrProtocol
		}
		switch f.Kind {
		case wire.Kind_CALL, wire.Kind_OPEN:
			if !session.begin(f) {
				return pipe.ErrProtocol
			}
		case wire.Kind_CANCEL, wire.Kind_DATA:
			session.mu.Lock()
			w := session.workers[f.Id]
			session.mu.Unlock()
			if w != nil && (f.Kind == wire.Kind_CANCEL || w.in == nil || len(f.Payload) > 262144 || !w.in.Try(f)) {
				w.cancel()
			}
		default:
			return pipe.ErrProtocol
		}
	}
}
func (g *controller) send(f *wire.Frame) {
	if !g.out.Try(f) {
		g.stop()
	}
}
func (g *controller) begin(f *wire.Frame) bool {
	kind := wire.Kind_REPLY
	if f.Kind == wire.Kind_OPEN {
		kind = wire.Kind_OPENED
	}
	reject := func(status int32) {
		g.send(&wire.Frame{Kind: kind, Id: f.Id, Status: status, Payload: []byte(`{"error":"command rejected"}`)})
	}
	if !access.Name(f.Device) || !routes.Allowed(f.Method, f.Path, f.Payload) || (f.Method == "WS") != (f.Kind == wire.Kind_OPEN) {
		reject(403)
		return true
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, ok := g.workers[f.Id]; ok {
		return false
	}
	if len(g.workers) >= 96 {
		reject(429)
		return true
	}
	w := &operation{}
	if f.Kind == wire.Kind_CALL {
		deadline := time.Now().Add(30 * time.Second)
		if f.DeadlineMs > 0 && time.UnixMilli(f.DeadlineMs).Before(deadline) {
			deadline = time.UnixMilli(f.DeadlineMs)
		}
		if time.Until(deadline) <= 0 {
			reject(504)
			return true
		}
		w.ctx, w.cancel = context.WithDeadline(g.ctx, deadline)
	} else {
		w.ctx, w.cancel = context.WithCancel(g.ctx)
		w.in = pipe.WithBudget(24, 1<<20, g.budget)
	}
	g.workers[f.Id] = w
	go func() {
		defer func() { w.cancel(); g.mu.Lock(); delete(g.workers, f.Id); g.mu.Unlock() }()
		if f.Kind == wire.Kind_OPEN {
			defer w.in.Discard()
			g.duplex(w, f)
			return
		}
		code, body := g.backend.Call(w.ctx, f)
		if len(body) > pipe.MaxPayload || code < 200 || code > 599 {
			code = 502
			body = []byte(`{"error":"invalid product response"}`)
		}
		g.send(&wire.Frame{Kind: kind, Id: f.Id, Status: int32(code), Payload: body})
	}()
	return true
}
func (g *controller) duplex(w *operation, f *wire.Frame) {
	ch, err := g.backend.Open(w.ctx, f)
	if err != nil {
		g.send(&wire.Frame{Kind: wire.Kind_OPENED, Id: f.Id, Status: 503})
		return
	}
	defer ch.Close()
	g.send(&wire.Frame{Kind: wire.Kind_OPENED, Id: f.Id, Status: 200})
	defer g.send(&wire.Frame{Kind: wire.Kind_CLOSE, Id: f.Id})
	go func() {
		defer w.cancel()
		for {
			msg, err := w.in.Pop(w.ctx, nil)
			if err != nil || w.ctx.Err() != nil {
				return
			}
			ctx, cancel := context.WithTimeout(w.ctx, 5*time.Second)
			err = ch.Write(ctx, msg.Payload)
			cancel()
			if err != nil {
				return
			}
		}
	}()
	for {
		data, err := ch.Read(w.ctx)
		if err != nil || len(data) > pipe.MaxPayload || w.ctx.Err() != nil {
			return
		}
		g.send(&wire.Frame{Kind: wire.Kind_DATA, Id: f.Id, Payload: data})
	}
}
