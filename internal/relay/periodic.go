package relay

import (
	"math/rand/v2"
	"sync"
	"time"
)

// One timer per live stream. Use the scheduled time, not the completion
// time, so store latency never lengthens the regular authorization interval.
// A missed interval triggers one immediate catch-up. Never run concurrent
// calls for a slow stream. close prevents rearming a callback in flight.
type periodic struct {
	mu    sync.Mutex
	timer *time.Timer
	next  time.Time
	step  time.Duration
	check func() bool
}

func every(step time.Duration, check func() bool) *periodic {
	if step <= 0 {
		panic("invalid check interval")
	}
	// Spread the first recheck across one period even after a mass redial.
	// This can only bring the first check forward.
	first := step - rand.N(step)
	p := &periodic{step: step, next: time.Now().Add(first), check: check}
	p.mu.Lock()
	p.timer = time.AfterFunc(first, p.fire)
	p.mu.Unlock()
	return p
}
func (p *periodic) fire() {
	p.mu.Lock()
	active := p.timer != nil
	p.mu.Unlock()
	if !active || !p.check() {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.timer == nil {
		return
	}
	p.next = p.next.Add(p.step)
	wait := time.Until(p.next)
	if wait < 0 {
		p.next = time.Now()
		wait = 0
	}
	p.timer.Reset(wait)
}
func (p *periodic) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.timer != nil {
		p.timer.Stop()
		p.timer = nil
	}
}
