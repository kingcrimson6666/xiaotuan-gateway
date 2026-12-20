package main

import (
	"sync"
	"sync/atomic"
	"time"
)

type endurance struct {
	Seconds                             float64
	Replaced, Restored, Delivered, Late int64
	Windows                             []traffic
	WindowRTT                           [][]bin
	RefreshMS                           []int64
}

// The other half remains active. Only idle clients refresh. The signed
// observation tokens always keep the normal 14-minute lifetime.
func (s *sandbox) rotate(o options, c *counters, first, half int) (int64, time.Duration) {
	for i := first; i < first+half; i++ {
		s.renew(i, o, 1, time.Now().Add(14*time.Minute))
	}
	select {
	case <-time.After(3 * time.Second):
	case <-s.ctx.Done():
		return 0, 0
	}
	start := rawNow()
	s.parallel(2*half, 32, 0, func(j int) {
		d := &s.jobs[first+j/2]
		if j%2 == 0 {
			_ = d.main.CloseNow()
		} else {
			_ = d.events.CloseNow()
		}
	})
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for i := first; i < first+half; i++ {
		for _, ch := range s.jobs[i].closed {
			select {
			case <-ch:
			case <-deadline.C:
				return 0, elapsedRaw(start)
			case <-s.ctx.Done():
				return 0, elapsedRaw(start)
			}
		}
		s.jobs[i].flight.Store(nil)
	}
	var restored atomic.Int64
	s.parallel(2*half, 48, o.DialRate, func(j int) {
		if s.openOne(first+j/2, j%2, c) {
			restored.Add(1)
		}
	})
	return restored.Load(), elapsedRaw(start)
}

// No gateway restart or database reset between sampling windows. Each new
// window switches active devices, drains outstanding sends, and checks every
// reply. The elapsed clock includes transitions between windows.
func (s *sandbox) soak(o options, r *result, c *counters) {
	x := &endurance{}
	r.Endurance = x
	r.Error = "incomplete rotation"
	half := len(s.jobs) / 2
	r.Begin = s.scrape()
	r.Before = readResources(s.pid)
	start := rawNow()
	good := true
	for index := 0; index < o.Cycles; index++ {
		l := newLoad(o, false)
		l.offset = (index % 2) * half
		l.base += index * 1000000
		part := &result{Start: r.Start}
		stop := s.monitor(s.ctx, o, part, l)
		var wg sync.WaitGroup
		wg.Go(func() {
			select {
			case <-time.After(time.Duration(o.Seconds) * time.Second / 4):
			case <-s.ctx.Done():
				return
			}
			n, elapsed := s.rotate(o, c, half-l.offset, half)
			x.Replaced += int64(2 * half)
			x.Restored += n
			x.RefreshMS = append(x.RefreshMS, elapsed.Milliseconds())
		})
		s.drive(l, "ws")
		wg.Wait()
		stop()
		x.Seconds = elapsedRaw(start).Seconds()
		for _, v := range part.Trace {
			v.Second += index * o.Seconds
			r.Trace = append(r.Trace, v)
		}
		r.MissedSamples += part.MissedSamples
		r.ResourceStop = r.ResourceStop || part.ResourceStop
		window := l.result()
		x.Windows = append(x.Windows, window)
		x.WindowRTT = append(x.WindowRTT, l.response.points())
		x.Delivered += window.Received
		x.Late += window.Late
		if !window.clean() || x.Replaced != x.Restored || s.ctx.Err() != nil || r.ResourceStop || c.corrupt.Load() != 0 || s.guards.Load() != 0 || c.disconnected.Load() != x.Replaced || len(part.Trace) < o.Seconds-1 {
			good = false
			break
		}
	}
	r.After = readResources(s.pid)
	r.End = s.scrape()
	r.Changes = diff(r.Begin, r.End)
	if good {
		s.finalProbes(c, r)
	}
	r.ProbeFailed = c.probeFailed.Load()
	r.DialFailed = c.dialFailed.Load()
	r.Disconnections = c.disconnected.Load()
	r.IdentityErrors = c.corrupt.Load() + s.guards.Load()
	r.AdmissionFailures = c.admit.reasons
	for _, n := range s.nodes {
		r.Reopens += int64(n.Sessions.Load()) - 1
	}
	s.drain(c, r)
	r.Paced = x.Delivered > 0 && x.Late*1000 <= x.Delivered
	r.Integrity = good && r.Drained && r.MissedSamples == 0 && r.Disconnections == x.Replaced && r.Ready == r.FinalProbes && r.ProbeFailed+r.DialFailed+r.IdentityErrors+r.Reopens == 0 && r.End["ag_devices"] == r.Ready && r.End["ag_agents"] == int64(o.Accounts) && r.Changes["ag_ws_frames_total"] == x.Delivered+x.Restored && r.Changes["ag_drops_total"]+r.Changes["ag_rejections_total"]+r.Changes["ag_queue_rejections_total"]+r.Changes["ag_timeouts_total"] == 0
	if r.Integrity {
		r.Error = ""
	}
}
