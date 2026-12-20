package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

const batchProto = "pa-native-batch-v1"
const pauseRead = 0xffff1000
const ctrlApproval = "/v1/security/approvals"
const ctrlRead = "/v1/conversations/test/read"
const ctrlSubmit = "/v1/requests"
const ctrlReplay = "/v1/requests/test"

type receivedFrames struct {
	raw    []byte
	offset int
}

func (r *receivedFrames) read(ctx context.Context, c *websocket.Conn, batched bool) (websocket.MessageType, []byte, error) {
	if r.offset < len(r.raw) {
		return r.next()
	}
	typ, p, e := c.Read(ctx)
	if e != nil || !batched || typ != websocket.MessageBinary {
		return typ, p, e
	}
	if !batchValid(p) {
		return 0, nil, errors.New("bad batch")
	}
	r.raw = p
	r.offset = 0
	return r.next()
}
func (r *receivedFrames) next() (websocket.MessageType, []byte, error) {
	n := int(binary.BigEndian.Uint32(r.raw[r.offset:]))
	r.offset += 4
	p := r.raw[r.offset : r.offset+n]
	r.offset += n
	if r.offset == len(r.raw) {
		r.raw = nil
		r.offset = 0
	}
	return websocket.MessageText, p, nil
}
func batchValid(raw []byte) bool {
	if len(raw) > 32768 {
		return false
	}
	n := 0
	for len(raw) > 0 {
		if len(raw) < 4 {
			return false
		}
		size := int(binary.BigEndian.Uint32(raw))
		raw = raw[4:]
		if size < 1 || size > len(raw) {
			return false
		}
		n++
		if n > 32 {
			return false
		}
		raw = raw[size:]
	}
	return n >= 2
}

func wirePacket(id, size int, delta bool) []byte {
	if !delta {
		return packet(id, size)
	}
	prefix := fmt.Sprintf(`{"s":"%08x","n":"00000000","jsonrpc":"2.0","method":"event","params":{"type":"message.delta","session_id":"sa","payload":{"text":"z","turn_id":"t","segment":1,"offset":100000000},"seq":100000000},"pad":"`, id)
	p := bytes.Repeat([]byte{'z'}, size)
	copy(p, prefix)
	copy(p[size-2:], `"}`)
	return p
}

func markData(p []byte, n int, delta bool) {
	stamp(p, n)
	if !delta {
		return
	}
	// Keep exactly nine decimal digits and increment UTF-16 text offset by
	// the same unit as each one-character payload. Never re-encode on receive.
	var buf [16]byte
	digits := strconv.AppendInt(buf[:0], int64(100000000+n), 10)
	at := bytes.Index(p, []byte(`"offset":`)) + len(`"offset":`)
	copy(p[at:], digits)
	at = bytes.LastIndex(p, []byte(`"seq":`)) + len(`"seq":`)
	copy(p[at:], digits)
}

type mixed struct {
	Slow, Background, BackgroundWrites, BackgroundReturned, Controls, Events, Failures, StalledClosed, Restored, Probed int64
	ControlsUS, EventsUS                                                                                                quantiles
	StartGround, EndGround                                                                                              int64
	HealthyOK, Safe                                                                                                     bool
}
type stress struct {
	merged                                                        bool
	first, last, size                                             int
	ledger                                                        sync.Map
	resume                                                        chan struct{}
	backgroundWrites, backgroundDelivered, fail, controls, events atomic.Int64
	controlTime, eventTime                                        histogram
}

func (s *sandbox) control(ctx context.Context, id int, path string) bool {
	start := rawNow()
	method := "GET"
	var body io.Reader
	if path == ctrlRead || path == ctrlSubmit {
		method = "POST"
		body = bytes.NewReader(packet(id, 128))
	}
	c, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	req, err := http.NewRequestWithContext(c, method, s.api+path, body)
	if err != nil {
		return false
	}
	req.Header.Set("Authorization", s.jobs[id].auth)
	req.Header.Set("Content-Type", "application/json")
	res, err := s.net.Do(req)
	if err != nil {
		return false
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, 2048))
	if err != nil || res.StatusCode != 200 || !bytes.Equal(raw, packet(id, 128)) {
		return false
	}
	s.mix.controlTime.add(elapsedRaw(start).Microseconds())
	s.mix.controls.Add(1)
	return true
}
func (s *sandbox) replay(ctx context.Context, first int, o options, path string) bool {
	for i := first; i < o.Active; i++ {
		if !s.control(ctx, i, path) || !s.control(ctx, i, ctrlApproval) {
			return false
		}
	}
	return true
}

// The final 1% of active lanes are tagged from the outset, in both runs.
// Their extra work never enters the reported healthy-stream denominator.
func (s *sandbox) mixedLoad(o options, r *result, c *counters) {
	t := s.mix
	bg := max(1, o.Active/100)
	first := o.Active - bg
	total := int64(bg)
	x := &mixed{Background: total}
	r.Mix = x
	if o.Slow {
		x.Slow = total
	}
	r.Error = "mixed exercise incomplete"
	subset := o
	subset.Active = first
	if o.Warm > 0 {
		l := newLoad(subset, true)
		s.drive(l, o.Mode)
		r.Warmup = l.result()
		if !r.Warmup.clean() {
			return
		}
	}
	if !s.replay(s.ctx, first, o, ctrlSubmit) {
		return
	}
	x.StartGround = t.controls.Load()
	r.Before = readResources(s.pid)
	r.Begin = s.scrape()
	if o.Slow {
		for i := first; i < o.Active; i++ {
			ctx, stop := context.WithTimeout(s.ctx, 4*time.Second)
			ok := s.probe(ctx, i, 0, pauseRead)
			stop()
			if !ok {
				return
			}
		}
	}
	measure := newLoad(subset, false)
	stopMonitor := s.monitor(s.ctx, o, r, measure)
	var wg sync.WaitGroup
	now := rawNow().Add(125 * time.Millisecond)

	for i := first; i < o.Active; i++ {
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(s.ctx, driveTimeout(o.Seconds))
			defer cancel()
			p := wirePacket(i, o.Size, true)
			for n := 0; n < o.Seconds*o.Rate; n++ {
				due := now.Add(time.Duration(n) * time.Second / time.Duration(o.Rate))
				if !rawSleep(ctx, due) {
					return
				}
				markData(p, 200000000+n, true)
				if s.jobs[i].main.Write(ctx, websocket.MessageText, p) != nil {
					if !o.Slow {
						t.fail.Add(1)
					}
					return
				}
				t.backgroundWrites.Add(1)
			}
		})
	}
	wg.Go(func() {
		// Approval polling, read receipts on alternate devices, and event push.
		for n := 0; n < 5*o.Seconds; n++ {
			if !rawSleep(s.ctx, now.Add(time.Duration(n)*200*time.Millisecond)) {
				return
			}
			id := n % first
			path := ctrlApproval
			if n%2 != 0 {
				path = ctrlRead
			}
			if !s.control(s.ctx, id, path) {
				t.fail.Add(1)
			}
			start := rawNow()
			ctx, cancel := context.WithTimeout(s.ctx, 2*time.Second)
			ok := s.probe(ctx, id, 1, 0xffff2000+n)
			cancel()
			if !ok {
				t.fail.Add(1)
			} else {
				t.events.Add(1)
				t.eventTime.add(elapsedRaw(start).Microseconds())
			}
		}
	})
	s.drive(measure, o.Mode)
	wg.Wait()
	stopMonitor()
	r.Measured = measure.result()
	r.RTT = measure.response.points()
	r.Schedule = measure.scheduled.points()
	r.SendLag = measure.lag.points()
	if o.Slow {
		close(t.resume)
		for i := first; i < o.Active; i++ {
			select {
			case <-s.jobs[i].closed[0]:
				x.StalledClosed++
			case <-time.After(4 * time.Second):
				return
			}
		}
	} else if !waitFor(s.ctx, 4*time.Second, func() bool { return t.backgroundDelivered.Load() == t.backgroundWrites.Load() }) {
		return
	}
	r.End = s.scrape()
	r.After = readResources(s.pid)
	r.Changes = diff(r.Begin, r.End)
	if o.Slow {
		for i := first; i < o.Active; i++ {
			if s.openOne(i, 0, c) {
				x.Restored++
			}
		}
	}
	x.BackgroundWrites = t.backgroundWrites.Load()
	x.BackgroundReturned = t.backgroundDelivered.Load()
	x.Controls = t.controls.Load() - x.StartGround
	x.Events = t.events.Load()
	x.ControlsUS = t.controlTime.summary()
	x.EventsUS = t.eventTime.summary()
	if !s.replay(s.ctx, first, o, ctrlReplay) {
		return
	}
	x.EndGround = t.controls.Load() - x.Controls - x.StartGround
	s.finalProbes(c, r)
	x.Probed = r.FinalProbes
	r.Disconnections = c.disconnected.Load()
	r.IdentityErrors = c.corrupt.Load() + s.guards.Load()
	r.DialFailed = c.dialFailed.Load()
	for _, n := range s.nodes {
		r.Reopens += int64(n.Sessions.Load()) - 1
	}
	s.drain(c, r)
	x.Failures = t.fail.Load() + c.probeFailed.Load() + r.DialFailed + r.IdentityErrors + r.Reopens
	r.Paced = r.Measured.Late*1000 <= r.Measured.Planned
	x.HealthyOK = r.Measured.clean() && x.Failures == 0 && r.Drained && r.FinalProbes == r.Ready && x.Controls == int64(5*o.Seconds) && x.Events == x.Controls && x.EndGround == 2*total && x.StartGround == 2*total && r.MissedSamples == 0 && !r.ResourceStop && x.ControlsUS.P99 <= 500000
	if o.Slow {
		x.Safe = x.StalledClosed == total && x.Restored == total && r.Disconnections == total && r.Changes["ag_stream_ping_failures_total"]+r.Changes["ag_queue_rejections_total"]+r.Changes["ag_drops_total"] >= total
	} else {
		x.Safe = x.BackgroundWrites == int64(o.Seconds*o.Rate*bg) && x.BackgroundReturned == x.BackgroundWrites && r.Disconnections == 0
	}
	r.Integrity = x.HealthyOK && x.Safe
	if r.Integrity {
		r.Error = ""
	}
}
