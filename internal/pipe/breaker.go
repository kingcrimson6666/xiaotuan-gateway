package pipe

import (
	"sync"
	"time"
)

// A Circuit belongs to a single service on one connector registration.
// Replacing a connection discards both its history and pending probes.
// The usable zero value admits traffic. No goroutine, timer or key cache.
type Circuit struct {
	mu         sync.Mutex
	generation uint64
	failures   int
	backoff    time.Duration
	retryAt    time.Time
	probing    bool
}

const (
	failureThreshold = 4
	firstBackoff     = 2 * time.Second
	maxBackoff       = 30 * time.Second
)

type Outcome uint8

const (
	Neutral Outcome = iota // local admission, cancellation, auth or business denial
	Healthy
	Failed
)

type Transition uint8

const (
	Unchanged Transition = iota
	Opened
	Recovered
)

// Attempt is owned by one request. Finish it once, including on cancellation.
type Attempt struct {
	circuit    *Circuit
	generation uint64
	probe      bool
}

func (a Attempt) Probe() bool { return a.probe }

func (c *Circuit) state() (tripped, probing bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.retryAt.IsZero(), c.probing
}

// Begin reserves the only probe once the cooldown elapses. A positive
// duration means no work may be sent. No failed operation is replayed.
func (c *Circuit) Begin(now time.Time) (Attempt, time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.probing {
		return Attempt{}, time.Second
	}
	if wait := c.retryAt.Sub(now); wait > 0 {
		return Attempt{}, wait
	}
	c.probing = !c.retryAt.IsZero()
	return Attempt{c, c.generation, c.probing}, 0
}

func (a *Attempt) Finish(result Outcome, now time.Time) Transition {
	c := a.circuit
	a.circuit = nil
	if c == nil {
		return Unchanged
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.generation != a.generation {
		// A result from before the trip cannot close a newer circuit.
		return Unchanged
	}
	if a.probe {
		c.probing = false
		c.generation++
	}
	switch result {
	case Healthy:
		c.failures = 0
		c.retryAt = time.Time{}
		c.backoff = 0
		if a.probe {
			return Recovered
		}
	case Failed:
		c.failures++
		if c.failures >= failureThreshold {
			c.backoff = min(maxBackoff, max(firstBackoff, 2*c.backoff))
			c.retryAt = now.Add(c.backoff)
			c.generation++
			return Opened
		}
	}
	return Unchanged
}
