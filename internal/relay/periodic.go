package relay

import (
	"hash/maphash"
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

var (
	phaseOrigin = time.Now()
	phaseSeed   = maphash.MakeSeed()
)

// Keep independently authenticated channels of the same device in the
// same collection window. Each channel checks its own authorization.
// The seed changes at process start. No identifiers are retained here.
func devicePhase(account, device string) uint64 {
	return maphash.String(phaseSeed, account+"\x00"+device)
}

// Return the next strictly future phase within one check interval.
// Normalize negative offsets for clocks that predate the process epoch.
func deviceDelay(elapsed, step time.Duration, key uint64) time.Duration {
	const slot = 20 * time.Millisecond
	if step < 8*slot || step%slot != 0 {
		return step - rand.N(step)
	}
	goal := time.Duration(key%uint64(step/slot)) * slot
	now := elapsed % step
	delay := (goal - now) % step
	if delay <= 0 {
		delay += step
	}
	return delay
}

func phasedCheck(step time.Duration, key uint64, check func() bool) *periodic {
	if step <= 0 {
		panic("invalid check interval")
	}
	now := time.Now()
	first := deviceDelay(now.Sub(phaseOrigin), step, key)
	p := &periodic{step: step, next: now.Add(first), check: check}
	p.mu.Lock()
	p.timer = time.AfterFunc(time.Until(p.next), p.fire)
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
