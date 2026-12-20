package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/coder/websocket"
)

const indexPos = len(`{"s":"00000000","n":"`)

func header(id int) []byte { return []byte(fmt.Sprintf(`{"s":"%08x",`, id)) }
func fromHex(p []byte) int {
	var buf [4]byte
	n, e := hex.Decode(buf[:], p)
	if e != nil || n != 4 {
		return -1
	}
	return int(binary.BigEndian.Uint32(buf[:]))
}
func belongs(p []byte, id int) bool {
	return len(p) > indexPos+8 && fromHex(p[6:14]) == id
}
func packet(id, size int) []byte {
	p := bytes.Repeat([]byte{'z'}, size)
	copy(p, fmt.Sprintf(`{"s":"%08x","n":"00000000","pad":"`, id))
	copy(p[size-2:], `"}`)
	return p
}
func stamp(p []byte, n int) {
	var seq [4]byte
	binary.BigEndian.PutUint32(seq[:], uint32(n))
	hex.Encode(p[indexPos:indexPos+8], seq[:])
}

type devicePair struct {
	closed       [2]chan struct{}
	auth         string
	main, events *websocket.Conn
	ack          [2]chan int
	flight       atomic.Pointer[train]
}
type train struct {
	ready   chan struct{}
	measure *load
	stamps  [512]atomic.Int64
	ack     atomic.Int64
}
type load struct {
	offset                                                                                             int
	deltas                                                                                             bool
	start                                                                                              reading
	spanRaw, spanGo                                                                                    time.Duration
	size, n, active, rate, seconds, base                                                               int
	sent, got, late, duplicate, order, corrupt, unknown, fail, reject, inTime, latest, peakOutstanding atomic.Int64
	response, scheduled, lag                                                                           histogram
}
type traffic struct {
	Planned, Sent, Received, Within, Missing, Duplicates, OutOfOrder, Corrupt, Stray, Failures, Rejected, Late, MaxOutstanding int64
	TimeSec, Goodput, RawWindowSec, GoWindowSec                                                                                float64
	ActualUS, PlannedUS, SendLagUS                                                                                             quantiles
}

func (l *load) result() traffic {
	planned := int64(l.active * l.n)
	sec := max(float64(l.seconds), float64(l.latest.Load())/1e9)
	r := traffic{Planned: planned, Sent: l.sent.Load(), Received: l.got.Load(), Within: l.inTime.Load(), Duplicates: l.duplicate.Load(), OutOfOrder: l.order.Load(), Corrupt: l.corrupt.Load(), Stray: l.unknown.Load(), Failures: l.fail.Load(), Rejected: l.reject.Load(), Late: l.late.Load(), TimeSec: sec, RawWindowSec: l.spanRaw.Seconds(), GoWindowSec: l.spanGo.Seconds(), MaxOutstanding: l.peakOutstanding.Load(), ActualUS: l.response.summary(), PlannedUS: l.scheduled.summary(), SendLagUS: l.lag.summary()}
	r.Missing = planned - r.Received
	if sec > 0 {
		r.Goodput = float64(r.Received) / sec
	}
	return r
}
func (l *load) due(id, seq int) int64 {
	return (int64(seq)*int64(l.active) + int64(id)) * 1e9 / int64(l.active*l.rate)
}
func (l *load) accept(id, n int, received, sent int64) {
	l.response.add((received - sent + 999) / 1000)
	l.scheduled.add((received - l.due(id-l.offset, n) + 999) / 1000)
	if received <= int64(l.seconds)*1e9 {
		l.inTime.Add(1)
	}
	recordMax(&l.latest, received)
	l.got.Add(1)
}
func (r traffic) clean() bool {
	return r.Planned == r.Sent && r.Planned == r.Received && r.Duplicates+r.OutOfOrder+r.Corrupt+r.Stray+r.Failures+r.Rejected == 0
}

func (s *sandbox) read(id, k int, c *websocket.Conn, r *counters) {
	d := &s.jobs[id]
	if done := d.closed[k]; done != nil {
		defer close(done)
	}
	defer func() {
		if !r.closing.Load() {
			r.disconnected.Add(1)
		}
	}()
	var check []byte
	var phase *train
	var frames receivedFrames
	var dummy int
	var stalled bool
	var testDelta []byte
	for {
		typ, p, err := frames.read(s.ctx, c, s.mix != nil && s.mix.merged && k == 0)
		if err != nil {
			return
		}
		current := d.flight.Load()
		var ns int64
		if current != nil {
			ns = elapsedRaw(current.measure.start).Nanoseconds()
		}
		if typ != websocket.MessageText || !belongs(p, id) {
			r.corrupt.Add(1)
			return
		}
		seq := fromHex(p[indexPos : indexPos+8])
		if s.mix != nil && seq >= 200000000 && seq < 0xffff0000 && k == 0 {
			if id < s.mix.first || id >= s.mix.last {
				r.corrupt.Add(1)
				return
			}
			if testDelta == nil {
				testDelta = wirePacket(id, s.mix.size, true)
			}
			markData(testDelta, 200000000+dummy, true)
			if !bytes.Equal(p, testDelta) {
				r.corrupt.Add(1)
				return
			}
			dummy++
			s.mix.backgroundDelivered.Add(1)
			continue
		}
		if seq < 0 {
			r.corrupt.Add(1)
			return
		}
		if seq >= 0xffff0000 {
			test := packet(id, 128)
			stamp(test, seq)
			if !bytes.Equal(p, test) {
				r.corrupt.Add(1)
				return
			}
			select {
			case d.ack[k] <- seq:
				if s.mix != nil && seq == pauseRead && !stalled {
					stalled = true
					select {
					case <-s.mix.resume:
					case <-s.ctx.Done():
						return
					}
				}
			default:
				r.corrupt.Add(1)
				return
			}
			continue
		}
		if current == nil || k != 0 || ns <= 0 {
			r.corrupt.Add(1)
			return
		}
		l := current.measure
		if phase != current {
			phase = current
			check = wirePacket(id, l.size, l.deltas)
		}
		n := seq - l.base
		next := int(current.ack.Load())
		if n < 0 || n >= l.n {
			l.unknown.Add(1)
			return
		}
		if n < next {
			l.duplicate.Add(1)
			continue
		}
		if n > next {
			l.order.Add(1)
			return
		}
		markData(check, seq, l.deltas)
		if !bytes.Equal(check, p) {
			l.corrupt.Add(1)
			return
		}
		sent := current.stamps[n%len(current.stamps)].Load()
		if sent <= 0 || sent > ns {
			l.unknown.Add(1)
			return
		}
		l.accept(id, n, ns, sent)
		current.ack.Add(1)
		if current.ready != nil {
			select {
			case current.ready <- struct{}{}:
			default:
				l.unknown.Add(1)
				return
			}
		}
	}
}
func (s *sandbox) probe(ctx context.Context, id, k, seq int) bool {
	d := &s.jobs[id]
	packet := packet(id, 128)
	stamp(packet, seq)
	if k == 0 {
		if d.main.Write(ctx, websocket.MessageText, packet) != nil {
			return false
		}
	} else {
		v := s.events[id].ch.Load()
		if v == nil || v.id != id {
			return false
		}
		select {
		case v.send <- packet:
		case <-ctx.Done():
			return false
		}
	}
	select {
	case got := <-d.ack[k]:
		return got == seq
	case <-ctx.Done():
		return false
	}
}

// Fixed labels only. Never export headers, bodies, peer addresses, or errors.
type admission struct {
	mu      sync.Mutex
	reasons map[string]int64
}

func (a *admission) failed(response *http.Response, err error) {
	reason := "transport"
	switch {
	case response != nil:
		reason = "status_" + fmt.Sprint(response.StatusCode)
	case errors.Is(err, context.DeadlineExceeded):
		reason = "timeout"
	case errors.Is(err, syscall.EADDRNOTAVAIL):
		reason = "no_local_address"
	case errors.Is(err, syscall.EADDRINUSE):
		reason = "address_in_use"
	case errors.Is(err, syscall.ECONNREFUSED):
		reason = "refused"
	case errors.Is(err, syscall.ECONNRESET):
		reason = "reset"
	case errors.Is(err, syscall.EMFILE):
		reason = "fd"
	case errors.Is(err, context.Canceled):
		reason = "cancel"
	case errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF):
		reason = "eof"
	case err == nil:
		reason = "subprotocol"
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.reasons == nil {
		a.reasons = map[string]int64{}
	}
	a.reasons[reason]++
}

type counters struct {
	admit                                                                     admission
	closing                                                                   atomic.Bool
	disconnected, corrupt, dialFailed, denied, dialOK, probeFailed, connected atomic.Int64
	latency                                                                   histogram
}

func (s *sandbox) openOne(id, k int, r *counters) bool {
	path, proto := "/api/ws", "hermes-gateway-v1"
	if s.mix != nil && s.mix.merged {
		proto = batchProto
	}
	if k == 1 {
		path, proto = "/v1/events?after=0", "pa-events-v1"
	}
	d := &s.jobs[id]
	ctx, cancel := context.WithTimeout(s.ctx, 12*time.Second)
	defer cancel()
	start := rawNow()
	c, resp, err := websocket.Dial(ctx, "wss"+s.api[5:]+path, &websocket.DialOptions{HTTPClient: s.peers[id%len(s.peers)], HTTPHeader: http.Header{"Authorization": {d.auth}}, Subprotocols: []string{proto}, CompressionMode: websocket.CompressionDisabled})
	if err != nil || c.Subprotocol() != proto {
		r.admit.failed(resp, err)
		if resp != nil && resp.StatusCode == 429 {
			r.denied.Add(1)
		}
		if c != nil {
			_ = c.CloseNow()
		}
		r.dialFailed.Add(1)
		return false
	}
	if k == 0 {
		d.main = c
	} else {
		d.events = c
	}
	d.ack[k] = make(chan int, 1)
	if s.cycling || s.endNode != nil || s.mix != nil {
		d.closed[k] = make(chan struct{})
	}
	r.connected.Add(1)
	s.wg.Go(func() { s.read(id, k, c, r) })
	if !s.probe(ctx, id, k, 0xffff0001) {
		r.probeFailed.Add(1)
		return false
	}
	r.dialOK.Add(1)
	r.latency.add(elapsedRaw(start).Microseconds())
	return true
}
func (s *sandbox) parallel(n, limit, rate int, task func(int)) {
	sem := make(chan struct{}, limit)
	var wg sync.WaitGroup
	start := rawNow()
	for i := 0; i < n; i++ {
		if s.ctx.Err() != nil {
			break
		}
		if rate > 0 {
			if !rawSleep(s.ctx, start.Add(time.Duration(i)*time.Second/time.Duration(rate))) {
				break
			}
		}
		sem <- struct{}{}
		wg.Go(func() { defer func() { <-sem }(); task(i) })
	}
	wg.Wait()
}
func (s *sandbox) openAll(o options, c *counters, r *result) {
	begin := rawNow()
	s.parallel(len(s.jobs)*2, 48, o.DialRate, func(i int) { s.openOne(i/2, i%2, c) })
	r.ConnectSec = elapsedRaw(begin).Seconds()
	r.Ready = c.dialOK.Load()
	r.Connected = c.connected.Load()
	r.DialFailed = c.dialFailed.Load()
	r.AdmissionFailures = c.admit.reasons
	r.Limited = c.denied.Load()
	r.HandshakeUS = c.latency.summary()
	r.ReadyRate = float64(r.Ready) / r.ConnectSec
}
func (s *sandbox) finalProbes(c *counters, r *result) {
	var done atomic.Int64
	ctx, cancel := context.WithTimeout(s.ctx, 30*time.Second)
	defer cancel()
	s.parallel(len(s.jobs)*2, 32, 0, func(i int) {
		if s.probe(ctx, i/2, i%2, 0xffff0002) {
			done.Add(1)
		} else {
			c.probeFailed.Add(1)
		}
	})
	r.FinalProbes = done.Load()
}
func (s *sandbox) disconnectAll(c *counters) {
	c.closing.Store(true)
	s.parallel(len(s.jobs)*2, 48, 0, func(i int) {
		d := &s.jobs[i/2]
		conn := d.main
		if i%2 == 1 {
			conn = d.events
		}
		if conn != nil {
			_ = conn.CloseNow()
		}
	})
}

func newLoad(o options, warm bool) *load {
	sec, base := o.Seconds, 100000000
	if warm {
		sec = o.Warm
		base = 0
	}
	return &load{deltas: o.Mixed, size: o.Size, n: o.Rate * sec, active: o.Active, rate: o.Rate, seconds: sec, base: base}
}

func (s *sandbox) drive(l *load, method string) {
	goStart := time.Now()
	const setup = 125 * time.Millisecond
	l.start = rawNow().Add(setup)
	end := l.start.Add(time.Duration(l.seconds) * time.Second)
	defer func() { l.spanRaw = elapsedRaw(l.start); l.spanGo = time.Since(goStart) - setup }()
	if l.active == 0 {
		rawSleep(s.ctx, end)
		return
	}
	ctx, cancel := context.WithTimeout(s.ctx, driveTimeout(l.seconds))
	defer cancel()
	var wg sync.WaitGroup
	for id := l.offset; id < l.offset+l.active; id++ {
		d := &s.jobs[id]
		t := &train{measure: l}
		if method == "closed" {
			t.ready = make(chan struct{}, 1)
		}
		d.flight.Store(t)
		wg.Go(func() {
			frame := wirePacket(id, l.size, l.deltas)
			timer := time.NewTimer(time.Hour)
			defer timer.Stop()
			for n := 0; n < l.n; n++ {
				if ctx.Err() != nil {
					return
				}
				due := l.due(id-l.offset, n)
				if !rawWait(ctx, timer, l.start.Add(time.Duration(due))) {
					return
				}
				markData(frame, l.base+n, l.deltas)
				stampNS := elapsedRaw(l.start).Nanoseconds()
				late := stampNS - due
				l.lag.add((late + 999) / 1000)
				if late > int64(time.Second)/int64(l.rate) {
					l.late.Add(1)
				}
				if method == "http" {
					s.sendHTTP(ctx, id, n, frame, l, stampNS)
				} else {
					outstanding := int64(n) + 1 - t.ack.Load()
					recordMax(&l.peakOutstanding, outstanding)
					if outstanding > int64(len(t.stamps)) {
						l.fail.Add(1)
						return
					}
					t.stamps[n%len(t.stamps)].Store(stampNS)
					if d.main.Write(ctx, websocket.MessageText, frame) != nil {
						l.fail.Add(1)
						return
					}
					l.sent.Add(1)
					if t.ready != nil {
						select {
						case <-t.ready:
						case <-ctx.Done():
							l.fail.Add(1)
							return
						}
					}
				}
			}
		})
	}
	wg.Wait()
	waitFor(ctx, 6*time.Second, func() bool { return l.got.Load() == l.sent.Load() || l.order.Load()+l.corrupt.Load()+l.fail.Load() > 0 })
	rawSleep(ctx, end)
}

func (s *sandbox) sendHTTP(ctx context.Context, id, n int, frame []byte, l *load, ns int64) {
	req, err := http.NewRequestWithContext(ctx, "POST", s.api+"/v1/requests", bytes.NewReader(frame))
	if err != nil {
		l.fail.Add(1)
		return
	}
	req.Header.Set("Authorization", s.jobs[id].auth)
	req.Header.Set("Content-Type", "application/json")
	l.sent.Add(1)
	res, err := s.net.Do(req)
	if err != nil {
		l.fail.Add(1)
		return
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, 4097))
	stamp := elapsedRaw(l.start).Nanoseconds()
	if res.StatusCode == 429 {
		l.reject.Add(1)
		return
	}
	if res.StatusCode != 200 || err != nil {
		l.fail.Add(1)
		return
	}
	if !bytes.Equal(frame, body) {
		l.corrupt.Add(1)
		return
	}
	l.accept(id, n, stamp, ns)
}

// drain applies the same release criterion to every workload. A closed WSS
// alone does not prove that queued frames and in-flight requests were freed.
func (s *sandbox) drain(c *counters, r *result) {
	s.disconnectAll(c)
	r.Drained = waitFor(s.ctx, 5*time.Second, func() bool {
		m := s.scrape()
		if m != nil && m["ag_devices"] == 0 && m["ag_queue_bytes"] == 0 && m["ag_commands_inflight"] == 0 {
			r.Released = m
			return true
		}
		return false
	})
	r.Drain = readResources(s.pid)
}
