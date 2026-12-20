package main

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"personal-agent/platform/internal/access"
	"personal-agent/platform/internal/lab"
)

// Restricted to the disposable, uid-checked Unix socket, synthetic IDs, and
// private child processes from this invocation. No host/path input.
type faultReport struct {
	ExpiryWallMS                                                                              int64
	Type                                                                                      string
	AffectedDevices, ClosedStreams, RecoveredStreams, RejectedOld, ChangedRows, ExtraSessions int64
	BlockedStatus                                                                             int
	ClosedMS, Recover99MS, RecoverAllMS                                                       int64
	ControlProbe, Fresh, Clean                                                                bool
}

func (s *sandbox) status(id int) int {
	ctx, done := context.WithTimeout(s.ctx, 7*time.Second)
	defer done()
	req, err := http.NewRequestWithContext(ctx, "GET", s.api+"/v1/gateway/me", nil)
	if err != nil {
		return 0
	}
	req.Header.Set("Authorization", s.jobs[id].auth)
	res, err := s.net.Do(req)
	if err != nil {
		return 0
	}
	_ = res.Body.Close()
	return res.StatusCode
}
func (s *sandbox) renew(id int, o options, epoch uint64, exp time.Time) {
	sig, e := s.verifier.SignAt(s.private, access.Person{Account: user(id / o.Devices), Device: device(id % o.Devices), Epoch: epoch, Expires: exp}, lab.FixtureIssuedAt(time.Now()))
	must(e)
	s.jobs[id].auth = "Bearer " + sig
}
func (s *sandbox) startNode(id int) {
	node := s.nodes[id]
	ctx, done := context.WithCancel(s.ctx)
	s.endNode[id] = done
	closed := make(chan struct{})
	s.ended[id] = closed
	s.wg.Go(func() { defer close(closed); _ = node.Run(ctx) })
}
func (s *sandbox) waitGone(first int, d time.Duration) int64 {
	ctx, done := context.WithTimeout(s.ctx, d)
	defer done()
	var stopped int64
	for i := first; i < len(s.jobs); i++ {
		for _, c := range s.jobs[i].closed {
			select {
			case <-c:
				stopped++
			case <-ctx.Done():
				return stopped
			}
		}
	}
	return stopped
}

func (s *sandbox) reconnect(first int, o options, c *counters, f *faultReport, at time.Time) bool {
	want := (len(s.jobs) - first) * 2
	prev := c.dialOK.Load()
	var mu sync.Mutex
	var times []int64
	s.parallel(want, 48, o.DialRate, func(i int) {
		if s.openOne(first+i/2, i%2, c) {
			mu.Lock()
			times = append(times, time.Since(at).Milliseconds())
			mu.Unlock()
		}
	})
	f.RecoveredStreams = c.dialOK.Load() - prev
	if f.RecoveredStreams != int64(want) || len(times) != want {
		return false
	}
	f.Recover99MS = times[(want*99+99)/100-1]
	f.RecoverAllMS = times[want-1]
	return f.Recover99MS <= 30000 && f.RecoverAllMS <= 60000
}

func (s *sandbox) drop(first int) {
	s.parallel((len(s.jobs)-first)*2, 32, 0, func(i int) {
		d := &s.jobs[first+i/2]
		if i%2 == 0 {
			_ = d.main.CloseNow()
		} else {
			_ = d.events.CloseNow()
		}
	})
}

// Model a database that has stopped answering by holding a write lock in a
// private fixture session. If the process exits MySQL releases it automatically.
// Never send a signal to a database server, touch a system account or change
// global variables. An application request must fail closed during the stall.
func (s *sandbox) stall(f *faultReport) bool {
	ctx, done := context.WithTimeout(s.ctx, 18*time.Second)
	defer done()
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return false
	}
	defer conn.Close()
	if _, err = conn.ExecContext(ctx, "LOCK TABLES ag_users WRITE"); err != nil {
		return false
	}
	defer func() { _, _ = conn.ExecContext(ctx, "UNLOCK TABLES") }()
	start := time.Now()
	f.BlockedStatus = s.status(0)
	f.ClosedStreams = s.waitGone(0, 9*time.Second)
	f.ClosedMS = time.Since(start).Milliseconds()
	return f.ClosedStreams == int64(2*len(s.jobs)) && f.BlockedStatus == 503
}

func (s *sandbox) changeEpoch(o options, first int) (int64, error) {
	tx, e := s.db.BeginTx(s.ctx, &sql.TxOptions{})
	if e != nil {
		return 0, e
	}
	defer tx.Rollback()
	var n int64
	for a := first / o.Devices; a < o.Accounts; a++ {
		result, err := tx.ExecContext(s.ctx, "UPDATE ag_devices SET epoch=epoch+1 WHERE account=? AND epoch=1", user(a))
		if err != nil {
			return 0, err
		}
		k, err := result.RowsAffected()
		if err != nil {
			return 0, err
		}
		n += k
	}
	return n, tx.Commit()
}
func (s *sandbox) runFault(o options, r *result, c *counters) {
	first := (o.Accounts - max(1, o.Accounts/10)) * o.Devices
	f := &faultReport{Type: o.Fault}
	if o.Fault == "stall" {
		first = 0
	}
	r.Fault = f
	r.Error = "recovery incomplete"
	if s.db == nil || o.Active > first || s.status(first) != 200 {
		return
	}
	r.Before = readResources(s.pid)
	r.Begin = s.scrape()
	l := newLoad(o, false)
	monitor := s.monitor(s.ctx, o, r, l)
	var drive sync.WaitGroup
	// Use separate live connections during the scoped incidents. A full-store
	// stall is a complete outage; account for it as such, not as throughput.
	drive.Go(func() { s.drive(l, "ws") })
	defer func() {
		drive.Wait()
		monitor()
		r.Measured = l.result()
		r.RTT = l.response.points()
		r.Schedule = l.scheduled.points()
		r.SendLag = l.lag.points()
	}()
	select {
	case <-time.After(2 * time.Second):
	case <-s.ctx.Done():
		return
	}
	f.AffectedDevices = int64(len(s.jobs) - first)
	expected := 2 * f.AffectedDevices
	epoch := uint64(1)
	start := time.Now()
	var expires time.Time
	switch o.Fault {
	case "devices":
		s.drop(first)
	case "connector":
		for i := first / o.Devices; i < o.Accounts; i++ {
			s.endNode[i]()
		}
		for i := first / o.Devices; i < o.Accounts; i++ {
			select {
			case <-s.ended[i]:
			case <-time.After(4 * time.Second):
				return
			}
		}
	case "epoch":
		n, e := s.changeEpoch(o, first)
		if e != nil || n != f.AffectedDevices {
			return
		}
		f.ChangedRows = n
		start = time.Now()
		epoch = 2
	case "expiry":
		s.drop(first)
		if s.waitGone(first, 4*time.Second) != expected {
			return
		}
		issued := time.Now()
		expiry := issued.Add(10 * time.Second).Truncate(time.Second)
		expires = expiry
		// A JWT expires on wall time. The transport deadline, like the
		// throughput clock, is monotonic. Retain both readings on VM clocks.
		start = issued.Add(expiry.Sub(issued))
		for i := first; i < len(s.jobs); i++ {
			s.renew(i, o, 1, expiry)
		}
		time.Sleep(2 * time.Second)
		if !s.reconnect(first, o, c, &faultReport{}, time.Now()) {
			return
		}
	case "stall":
		if !s.stall(f) {
			return
		}
		start = time.Now()
	default:
		return
	}
	if o.Fault != "stall" {
		f.ClosedStreams = s.waitGone(first, 16*time.Second)
		f.ClosedMS = time.Since(start).Milliseconds()
		if f.ClosedStreams != expected {
			return
		}
		if o.Fault == "epoch" || o.Fault == "expiry" {
			if o.Fault == "expiry" {
				f.ExpiryWallMS = time.Since(expires).Milliseconds()
				if f.ExpiryWallMS > 6000 || (f.ClosedMS < -100 && f.ExpiryWallMS < -100) {
					return
				}
				// If the VM clock stepped back, verify rejection at the actual
				// signed expiry. No leeway or change to the gateway verifier.
				if !waitFor(s.ctx, 6*time.Second, func() bool { return !time.Now().Before(expires) }) {
					return
				}
			}
			if f.ClosedMS > 6000 {
				return
			}
			var denied atomic.Int64
			want := 403
			if o.Fault == "expiry" {
				want = 401
			}
			s.parallel(int(f.AffectedDevices), 16, 0, func(i int) {
				if s.status(first+i) == want {
					denied.Add(1)
				}
			})
			f.RejectedOld = denied.Load()
			if f.RejectedOld != f.AffectedDevices {
				return
			}
			for i := first; i < len(s.jobs); i++ {
				s.renew(i, o, epoch, time.Now().Add(12*time.Minute))
			}
			time.Sleep(2 * time.Second)
		}
		if o.Fault == "connector" {
			for i := first / o.Devices; i < o.Accounts; i++ {
				s.startNode(i)
			}
		}
	}
	if !waitFor(s.ctx, 25*time.Second, func() bool {
		for _, n := range s.nodes {
			if !n.Ready.Load() {
				return false
			}
		}
		return s.scrape()["ag_agents"] == int64(o.Accounts)
	}) {
		return
	}
	if !s.reconnect(first, o, c, f, start) {
		return
	}
	f.Fresh = s.status(first) == 200
	f.ControlProbe = s.status(0) == 200
	drive.Wait()
	monitor()
	r.Measured = l.result()
	r.End = s.scrape()
	r.Changes = diff(r.Begin, r.End)
	s.finalProbes(c, r)
	r.ProbeFailed = c.probeFailed.Load()
	r.Disconnections = c.disconnected.Load()
	r.IdentityErrors = c.corrupt.Load() + s.guards.Load()
	for _, n := range s.nodes {
		f.ExtraSessions += int64(n.Sessions.Load()) - 1
	}
	r.Reopens = f.ExtraSessions
	r.DialFailed = c.dialFailed.Load()
	r.Limited = c.denied.Load()
	r.AdmissionFailures = c.admit.reasons
	r.After = readResources(s.pid)
	s.drain(c, r)
	if o.Fault == "expiry" {
		expected *= 2
	}
	r.Paced = r.Measured.Late*1000 <= r.Measured.Planned
	expectedSessions := int64(0)
	if o.Fault == "connector" {
		expectedSessions = f.AffectedDevices / int64(o.Devices)
	}
	sessionsOK := f.ExtraSessions == expectedSessions || o.Fault == "stall"
	f.Clean = sessionsOK && f.ControlProbe && f.Fresh && r.Drained && r.FinalProbes == r.Ready && r.Disconnections == expected && r.ProbeFailed+r.DialFailed+r.IdentityErrors == 0 && r.End["ag_devices"] == r.Ready && r.End["ag_agents"] == int64(o.Accounts) && !r.ResourceStop && r.MissedSamples == 0 && r.Measured.clean()
	r.Integrity = f.Clean
	if f.Clean {
		r.Error = ""
	} else {
		r.Error = fmt.Sprintf("recovery mismatch expected %d stream closures", expected)
	}
}
