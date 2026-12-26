package relay

import (
	"context"
	"net"
	"runtime"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// Pace new public TLS handshakes when existing streams are busy. Wait in
// Accept, before net/http schedules new handlers. No request bodies are
// held by this limiter. Internal handoff, gRPC and probes are separate.
type ingress struct {
	pressure setupPressure
	net.Listener
	ctx   context.Context
	stop  context.CancelFunc
	stats *Metrics
	mu    sync.Mutex
	at    time.Time
	count uint64
	cores int
	limit *rate.Limiter
}

// PublicIngress wraps the public listener once, before ServeTLS. The core
// budget is the process parallelism at startup.
func (s *Service) PublicIngress(ln net.Listener) net.Listener {
	ctx, stop := context.WithCancel(context.Background())
	cores := runtime.GOMAXPROCS(0)
	idle := ingressRate(cores, 0)
	s.Stats.IngressPerSec.Store(uint64(idle))
	return &ingress{
		Listener: ln, ctx: ctx, stop: stop, stats: &s.Stats,
		at: time.Now(), count: s.Stats.Writes.Load(), cores: cores,
		limit: rate.NewLimiter(idle, cores*2),
	}
}

// Estimate relative cost, without timing individual frames. Six WSS writes
// per second consume one unit of the startup handshake budget. This is
// traffic shaping. Authentication and CPU quotas are enforced separately.
// Leave capacity for new and reconnecting clients under sustained traffic.
func ingressRate(cores int, writes float64) rate.Limit {
	return rate.Limit(max(192*float64(cores), 1024*float64(cores)-writes/6))
}

func (l *ingress) reserve(now time.Time) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	if elapsed := now.Sub(l.at); elapsed >= 250*time.Millisecond {
		n := l.stats.Writes.Load()
		r := ingressRate(l.cores, float64(n-l.count)/elapsed.Seconds())
		l.count, l.at = n, now
		r = l.pressure.limit(r, l.cores, l.stats)
		l.limit.SetLimitAt(now, r)
		l.stats.IngressPerSec.Store(uint64(r))
	}
	return l.limit.ReserveN(now, 1).DelayFrom(now)
}

func (l *ingress) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	if d := l.reserve(time.Now()); d > 0 {
		l.stats.IngressPaced.Add(1)
		start := time.Now()
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-l.ctx.Done():
		case <-t.C:
		}
		l.stats.IngressDelayNS.Add(uint64(time.Since(start)))
	}
	if l.ctx.Err() != nil {
		_ = c.Close()
		return nil, net.ErrClosed
	}
	return c, nil
}

func (l *ingress) Close() error {
	l.stop()
	return l.Listener.Close()
}

// setupPressure is read only while holding ingress.mu. The arrival budget
// protects established streams if the write count underestimates current
// work. Idle intervals restore the normal traffic budget.
type setupPressure struct {
	samples, delayed uint64
	budget           rate.Limit
}

func (c *setupPressure) limit(demand rate.Limit, cores int, m *Metrics) rate.Limit {
	// Read the existing cumulative histogram once per sampling window.
	// No per-frame work and no account- or device-level state.
	bounds, n, _ := m.Up.Snapshot()
	var total, delayed uint64
	for i, count := range n {
		total += count
		if i >= len(bounds) || bounds[i] > 1000 {
			delayed += count
		}
	}
	d, slow := total-c.samples, delayed-c.delayed
	c.samples, c.delayed = total, delayed
	// Require enough observations before treating a small tail as load.
	// Each congested sample cuts the budget by a quarter. Healthy samples
	// restore capacity gradually without exceeding the write-based limit.
	if d < 128 || c.budget == 0 {
		c.budget = demand
	} else if slow*100 > d {
		c.budget = max(rate.Limit(96*cores), min(c.budget, demand)*.75)
	} else {
		c.budget = min(demand, c.budget+rate.Limit(24*cores))
	}
	return c.budget
}
