// Package pipe owns the bounded queues used on both sides of a tunnel.
// A queue has a single consumer. Its channels are never closed by producers.
package pipe

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"
	"personal-agent/platform/wire"
)

const (
	Version    = 1
	MaxPayload = 4 << 20
	MaxFrame   = MaxPayload + 8192
	MaxInput   = 128 << 10
)

var (
	ErrBusy     = errors.New("capacity reached")
	ErrOffline  = errors.New("link closed")
	ErrProtocol = errors.New("unexpected frame")
)

type item struct {
	f                *wire.Frame
	size             int64
	queued, received Stamp
}

// Budget charges queued bytes to both a per-computer ceiling and a process
// ceiling. In-flight network buffers are accounted separately by the transport.
type Budget struct {
	limit                int64
	parent               *Budget
	used, peak, rejected atomic.Int64
	residence            [12]atomic.Uint64
	ns                   atomic.Uint64
}

// The shared gateway budget owns queue residence statistics. Excludes
// network time, JSON parsing, handler execution and the negotiated batch timer.
var queueUS = [...]int64{10, 25, 50, 100, 250, 500, 1000, 2000, 5000, 10000, 50000}

func (b *Budget) record(elapsed time.Duration) {
	if b == nil || b.parent == nil {
		return
	}
	top := b.parent
	top.ns.Add(uint64(elapsed))
	for i, us := range queueUS {
		if elapsed <= time.Duration(us)*time.Microsecond {
			top.residence[i].Add(1)
			return
		}
	}
	top.residence[len(queueUS)].Add(1)
}
func (b *Budget) Durations() ([11]int64, [12]uint64, uint64) {
	var counts [12]uint64
	for i := range counts {
		counts[i] = b.residence[i].Load()
	}
	return queueUS, counts, b.ns.Load()
}

func NewBudget(limit int64, parent *Budget) *Budget {
	return &Budget{limit: limit, parent: parent}
}
func (b *Budget) Snapshot() (used, peak, rejected int64) {
	return b.used.Load(), b.peak.Load(), b.rejected.Load()
}
func (b *Budget) reserve(n int64) bool {
	if b == nil {
		return true
	}
	for {
		used := b.used.Load()
		if used+n > b.limit {
			b.reject()
			return false
		}
		if !b.used.CompareAndSwap(used, used+n) {
			continue
		}
		if !b.parent.reserve(n) {
			b.used.Add(-n)
			return false
		}
		for old := b.peak.Load(); old < used+n; old = b.peak.Load() {
			if b.peak.CompareAndSwap(old, used+n) {
				break
			}
		}
		return true
	}
}
func (b *Budget) reject() {
	for b != nil {
		b.rejected.Add(1)
		b = b.parent
	}
}
func (b *Budget) release(n int64) {
	for b != nil {
		b.used.Add(-n)
		b = b.parent
	}
}

type Queue struct {
	mu        sync.Mutex
	discarded bool
	budget    *Budget
	items     chan item
	used      atomic.Int64
	limit     int64
}

func NewQueue(count int, limit int64) *Queue {
	return WithBudget(count, limit, nil)
}
func WithBudget(count int, limit int64, budget *Budget) *Queue {
	return &Queue{items: make(chan item, count), limit: limit, budget: budget}
}
func (q *Queue) Discard() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.discarded = true
	for {
		select {
		case it := <-q.items:
			q.used.Add(-it.size)
			q.budget.release(it.size)
		default:
			return
		}
	}
}

// Try never waits on an unrelated stream. Senders transfer ownership of f.
func (q *Queue) Try(f *wire.Frame) bool { return q.tryAt(f, 0) }
func (q *Queue) tryAt(f *wire.Frame, received Stamp) bool {
	n := int64(proto.Size(f) + 64)
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.discarded {
		return false
	}
	if n > MaxFrame+64 || q.used.Load()+n > q.limit || len(q.items) == cap(q.items) {
		q.budget.reject()
		return false
	}
	if !q.budget.reserve(n) {
		return false
	}
	q.used.Add(n)
	q.items <- item{f, n, Mark(), received}
	return true
}
func (q *Queue) Pop(ctx context.Context, closed <-chan struct{}) (*wire.Frame, error) {
	it, err := q.take(ctx, closed)
	return it.f, err
}
func (q *Queue) take(ctx context.Context, closed <-chan struct{}) (item, error) {
	return q.takeUntil(ctx, closed, nil)
}
func (q *Queue) takeUntil(ctx context.Context, closed <-chan struct{}, wake <-chan time.Time) (item, error) {
	select {
	case <-wake:
		return item{}, context.DeadlineExceeded
	case <-ctx.Done():
		return item{}, ctx.Err()
	case <-closed:
		return item{}, ErrOffline
	case it := <-q.items:
		q.budget.record(time.Duration(Mark() - it.queued))
		q.used.Add(-it.size)
		q.budget.release(it.size)
		return it, nil
	}
}
func (q *Queue) WriteLoop(ctx context.Context, send func(*wire.Frame) error) error {
	return q.writeLoop(ctx, send, nil)
}
func (q *Queue) writeLoop(ctx context.Context, send func(*wire.Frame) error, up *Latency) error {
	for {
		it, err := q.take(ctx, nil)
		if err != nil {
			return err
		}
		if err = ctx.Err(); err != nil {
			return err
		}
		if err = send(it.f); err != nil {
			return err
		}
		if it.received != 0 && up != nil {
			up.Observe(it.received, Mark())
		}
	}
}
