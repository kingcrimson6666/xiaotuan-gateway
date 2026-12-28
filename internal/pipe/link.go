package pipe

import (
	"context"
	"math/rand/v2"
	"personal-agent/platform/wire"
	"sync"
	"time"
)

// Link scopes every correlation ID to exactly one connector registration.
type Link struct {
	Account, Instance string
	Generation        uint64
	// Failures are scoped to this exact registration and backend protocol.
	ProductHTTP, NativeHTTP, NativeSocket, EventsSocket Circuit
	queue                                               *Queue
	budget                                              *Budget
	closed                                              chan struct{}
	mu                                                  sync.Mutex
	next                                                uint64
	lanes                                               map[uint64]*Lane
	up                                                  *Latency
}
type Lane struct {
	link   *Link
	id     uint64
	done   chan struct{}
	recv   *Queue
	device string
}

func NewLink(account, instance string, gen uint64) *Link {
	return NewLimitedLink(account, instance, gen, nil)
}
func NewLimitedLink(account, instance string, gen uint64, shared *Budget) *Link {
	b := NewBudget(16<<20, shared)
	return &Link{Account: account, Instance: instance, Generation: gen, budget: b, queue: WithBudget(128, 8<<20, b),
		closed: make(chan struct{}), lanes: make(map[uint64]*Lane)}
}
func (l *Link) Done() <-chan struct{} { return l.closed }
func (l *Link) Active() int           { l.mu.Lock(); defer l.mu.Unlock(); return len(l.lanes) }
func (l *Link) Stop() {
	l.mu.Lock()
	defer l.mu.Unlock()
	select {
	case <-l.closed:
		return
	default:
		close(l.closed)
	}
	l.queue.Discard()
	for id, lane := range l.lanes {
		close(lane.done)
		lane.recv.Discard()
		delete(l.lanes, id)
	}
}
func (l *Link) Open(device string, f *wire.Frame) (*Lane, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	select {
	case <-l.closed:
		return nil, ErrOffline
	default:
	}
	if len(l.lanes) >= 96 {
		return nil, ErrBusy
	}
	l.next++
	size := 1
	if f.Kind == wire.Kind_OPEN {
		size = 32
	}
	ch := &Lane{link: l, id: l.next, done: make(chan struct{}), recv: WithBudget(size, MaxFrame+64, l.budget), device: device}
	f.Id = ch.id
	f.Device = device
	if !l.queue.Try(f) {
		return nil, ErrBusy
	}
	l.lanes[ch.id] = ch
	return ch, nil
}
func (c *Lane) Read(ctx context.Context) (*wire.Frame, error) {
	f, _, err := c.ReadTimed(ctx)
	return f, err
}
func (c *Lane) ReadTimed(ctx context.Context) (*wire.Frame, Stamp, error) {
	return c.ReadUntil(ctx, nil)
}

// ReadUntil also supports a caller-owned batching timer. A wake does not
// consume a frame, cancel the lane or extend its authorization deadline.
func (c *Lane) ReadUntil(ctx context.Context, wake <-chan time.Time) (*wire.Frame, Stamp, error) {
	it, err := c.recv.takeUntil(ctx, c.done, wake)
	if err != nil {
		return nil, 0, err
	}
	select {
	case <-c.done:
		return nil, 0, ErrOffline
	default:
		return it.f, it.received, nil
	}
}
func (c *Lane) Write(data []byte) error { return c.WriteTimed(data, Mark()) }
func (c *Lane) WriteTimed(data []byte, received Stamp) error {
	l := c.link
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.lanes[c.id] != c {
		return ErrOffline
	}
	if !l.queue.tryAt(&wire.Frame{Kind: wire.Kind_DATA, Id: c.id, Payload: data}, received) {
		return ErrBusy
	}
	return nil
}
func (c *Lane) Close() { c.release(true) }
func (c *Lane) release(cancel bool) {
	l := c.link
	l.mu.Lock()
	if l.lanes[c.id] != c {
		l.mu.Unlock()
		return
	}
	delete(l.lanes, c.id)
	close(c.done)
	c.recv.Discard()
	failed := cancel && !l.queue.Try(&wire.Frame{Kind: wire.Kind_CANCEL, Id: c.id})
	l.mu.Unlock()
	// If even cancellation cannot be delivered the entire stream must resync.
	if failed {
		l.Stop()
	}
}
func (l *Link) Call(ctx context.Context, device string, f *wire.Frame) (*wire.Frame, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.Kind = wire.Kind_CALL
	if deadline, ok := ctx.Deadline(); ok {
		f.DeadlineMs = deadline.UnixMilli()
	}
	ch, err := l.Open(device, f)
	if err != nil {
		return nil, err
	}
	reply, err := ch.Read(ctx)
	ch.release(err != nil)
	if err != nil {
		return nil, err
	}
	if reply.Kind != wire.Kind_REPLY || reply.Status < 200 || reply.Status > 599 {
		return nil, ErrProtocol
	}
	return reply, nil
}
func (l *Link) receive(f *wire.Frame) error { return l.receiveAt(f, Mark()) }
func (l *Link) receiveAt(f *wire.Frame, received Stamp) error {
	switch f.Kind {
	case wire.Kind_PONG:
		return nil
	case wire.Kind_REPLY, wire.Kind_OPENED, wire.Kind_DATA, wire.Kind_CLOSE:
	default:
		return ErrProtocol
	}
	if f.Id == 0 || len(f.Payload) > MaxPayload {
		return ErrProtocol
	}
	l.mu.Lock()
	c := l.lanes[f.Id]
	l.mu.Unlock()
	if c != nil && !c.recv.tryAt(f, received) {
		c.Close()
	}
	return nil
}

type Stream interface {
	Context() context.Context
	Send(*wire.Frame) error
	Recv() (*wire.Frame, error)
}

// Serve returns when either pump fails. The owner must cancel the underlying
// transport on return so a blocked gRPC Send/Recv will be interrupted.
func (l *Link) Serve(s Stream, interval time.Duration, valid func(context.Context) bool) error {
	ctx, cancel := context.WithCancel(s.Context())
	defer cancel()
	defer l.Stop()
	errs := make(chan error, 2)
	beat := make(chan struct{}, 1)
	go func() { errs <- l.queue.writeLoop(ctx, s.Send, l.up) }()
	go func() {
		for {
			f, err := s.Recv()
			if err != nil {
				errs <- err
				return
			}
			if err = l.receiveAt(f, Mark()); err != nil {
				errs <- err
				return
			}
			if f.Kind == wire.Kind_PONG {
				select {
				case beat <- struct{}{}:
				default:
				}
			}
		}
	}()
	// The first owner check can only move forward. Keep recurring
	// checks anchored to their scheduled times despite store latency.
	t := time.NewTimer(ownerDelay(time.Since(epoch), interval, rand.N(interval)))
	defer t.Stop()
	last := time.Now()
	// A database read wakes its cohort together. Spread only the
	// transport ping over the next slot. The independent timer lets
	// cancellation and authorization checks proceed without waiting.
	var ping <-chan time.Time
	var pingTimer *time.Timer
	if interval >= time.Second {
		pingTimer = time.NewTimer(time.Hour)
		pingTimer.Stop()
		defer pingTimer.Stop()
	}

	for {
		select {
		case err := <-errs:
			return err
		case <-ctx.Done():
			return ctx.Err()
		case <-l.closed:
			return ErrOffline
		case <-beat:
			last = time.Now()
		case now := <-t.C:
			t.Reset(max(0, time.Until(now.Add(interval))))
			if now.Sub(last) > 3*interval || !valid(ctx) {
				return ErrOffline
			}
			if pingTimer != nil {
				if ping == nil {
					pingTimer.Reset(rand.N(ownerSlot))
					ping = pingTimer.C
				}
			} else if !l.queue.Try(&wire.Frame{Kind: wire.Kind_PING}) {
				return ErrBusy
			}
		case <-ping:
			ping = nil
			if !l.queue.Try(&wire.Frame{Kind: wire.Kind_PING}) {
				return ErrBusy
			}
		}
	}
}

// ObserveUplink is set once, before the registration is published.
func (l *Link) ObserveUplink(h *Latency) { l.up = h }

const ownerSlot = 50 * time.Millisecond

// Owner-only cohorts coalesce lookups from nearby tunnels. A random choice
// of 50 ms slots spreads a four-second cycle over 80 cohorts. The first
// deadline never goes beyond one full interval. Device phases are scheduled separately.
func ownerDelay(elapsed, step, random time.Duration) time.Duration {
	const slot = ownerSlot
	if step < 8*slot || step%slot != 0 {
		return step - random
	}
	// Normalize the phase when the test clock predates the process epoch.
	phase := (elapsed%slot + slot) % slot
	return slot - phase + random/slot*slot
}
