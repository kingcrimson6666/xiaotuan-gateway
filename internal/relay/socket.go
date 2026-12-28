package relay

import (
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"golang.org/x/time/rate"
	"personal-agent/platform/internal/access"
	"personal-agent/platform/internal/pipe"
	"personal-agent/platform/internal/routes"
	"personal-agent/platform/wire"
)

const (
	nativeProtocol = "hermes-gateway-v1"
	eventsProtocol = "pa-events-v1"
	ticketProtocol = "hermes-gateway-ticket."
)

type ticket struct {
	owner   access.Person
	purpose string
	expires time.Time
}
type socket struct {
	owner access.Person
	ctx   context.Context
	stop  context.CancelFunc
}

const (
	ticketLifetime       = 15 * time.Second
	ticketSweepThreshold = 1024
	maxTickets           = 4096
)

func (s *Service) issue(p access.Person, purpose string) (string, bool) {
	key := access.Secret()
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if len(s.tickets) >= ticketSweepThreshold && !now.Before(s.nextTicketExpiry) {
		s.sweepTickets(now)
	}
	if len(s.tickets) >= maxTickets {
		return "", false
	}
	expires := now.Add(ticketLifetime)
	if s.nextTicketExpiry.IsZero() || expires.Before(s.nextTicketExpiry) {
		s.nextTicketExpiry = expires
	}
	s.tickets[key] = ticket{p, purpose, expires}
	return key, true
}

// Caller holds mu. Early consumption or revocation can leave a stale lower
// bound, which triggers one early sweep, never a late expiry check on use.
func (s *Service) sweepTickets(now time.Time) {
	s.nextTicketExpiry = time.Time{}
	for id, t := range s.tickets {
		if !now.Before(t.expires) {
			delete(s.tickets, id)
		} else if s.nextTicketExpiry.IsZero() || t.expires.Before(s.nextTicketExpiry) {
			s.nextTicketExpiry = t.expires
		}
	}
}

func (s *Service) authenticate(r *http.Request) (access.Person, error) {
	if s.Cluster != nil {
		if p, ok := s.Cluster.Imported(r); ok {
			return p, nil
		}
	}
	if token := access.ParseBearer(r.Header.Get("Authorization")); token != "" {
		return s.Verifier.Verify(token)
	}
	key, purpose := "", ""
	switch {
	case r.URL.Path == routes.Native:
		for _, v := range strings.Split(r.Header.Get("Sec-WebSocket-Protocol"), ",") {
			if raw, ok := strings.CutPrefix(strings.TrimSpace(v), ticketProtocol); ok {
				if key != "" {
					return access.Person{}, access.ErrDenied
				}
				key = raw
				purpose = "interactive"
			}
		}
	case strings.HasPrefix(r.URL.Path, "/api/"):
		key = r.Header.Get("X-Hermes-Gateway-Ticket")
		purpose = "native-http"
	}
	if key == "" {
		return access.Person{}, access.ErrDenied
	}
	if s.Cluster != nil {
		return s.Cluster.TakeTicket(r.Context(), key, purpose)
	}
	s.mu.Lock()
	t, ok := s.tickets[key]
	delete(s.tickets, key)
	s.mu.Unlock()
	now := time.Now()
	if !ok || t.purpose != purpose || !now.Before(t.expires) || !t.owner.Expires.After(now) {
		return access.Person{}, access.ErrDenied
	}
	return t.owner, nil
}
func (s *Service) disconnect(account, device string) {
	matches := func(p access.Person) bool { return p.Account == account && (device == "" || p.Device == device) }
	s.mu.Lock()
	for k, t := range s.tickets {
		if matches(t.owner) {
			delete(s.tickets, k)
		}
	}
	var targets []*socket
	for sock := range s.sockets[account] {
		if matches(sock.owner) {
			targets = append(targets, sock)
		}
	}
	s.mu.Unlock()
	for _, sock := range targets {
		sock.stop()
	}
}
func (s *Service) stream(w http.ResponseWriter, r *http.Request, l *pipe.Link, b access.Binding, sub *socket) {
	ctx, stop, p := sub.ctx, sub.stop, sub.owner
	proto := eventsProtocol
	native := r.URL.Path == routes.Native
	if native {
		proto = nativeProtocol
	}
	offered := false
	for _, v := range strings.Split(r.Header.Get("Sec-WebSocket-Protocol"), ",") {
		if native && strings.TrimSpace(v) == BatchProtocol {
			offered = true
			proto = BatchProtocol
			break
		}
		if strings.TrimSpace(v) == proto {
			offered = true
		}
	}
	if !offered || !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		fail(w, 400, "protocol_required")
		return
	}
	attempt, ok := s.admitUpstream(w, r.URL.Path, l)
	if !ok {
		return
	}
	lane, err := l.Open(p.Device, &wire.Frame{Kind: wire.Kind_OPEN, Method: "WS", Path: r.URL.RequestURI()})
	if err != nil {
		s.finishUpstream(&attempt, ctx, p.Expires, 0, err)
		fail(w, 503, "channel_unavailable")
		return
	}
	defer lane.Close()
	wait, cancel := context.WithTimeout(ctx, 12*time.Second)
	ack, err := lane.Read(wait)
	cancel()
	if err == nil && (ack.Kind != wire.Kind_OPENED || (ack.Status != 200 && ack.Status < 400) || ack.Status > 599) {
		err = pipe.ErrProtocol
	}
	s.finishUpstream(&attempt, ctx, p.Expires, ack.GetStatus(), err)
	if err != nil || ack.Kind != wire.Kind_OPENED || ack.Status != 200 {
		fail(w, 503, "agent_stream_unavailable")
		return
	}
	if !s.valid(ctx, p, b) {
		fail(w, 403, "authorization_changed")
		return
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{proto}, CompressionMode: websocket.CompressionDisabled})
	if err != nil {
		return
	}
	// One cancellation hook owns both directions for the lifetime of the
	// socket. A blocked read or write must be interrupted on expiry, revoke,
	// shutdown or a slow consumer, even while the peer sends nothing.
	detach := context.AfterFunc(ctx, func() { _ = conn.CloseNow() })
	defer func() {
		if detach() {
			_ = conn.CloseNow()
		}
	}()
	conn.SetReadLimit(maxSocketInput)
	s.Stats.Devices.Add(1)
	defer s.Stats.Devices.Add(-1)
	limiter := rate.NewLimiter(120, 240)
	go func() {
		defer stop()
		for ctx.Err() == nil {
			kind, src, err := conn.Reader(context.Background())
			if err != nil || !native || kind != websocket.MessageText {
				return
			}
			data, err := readPayload(src)
			received := pipe.Mark()
			if err != nil || ctx.Err() != nil {
				return
			}
			if !limiter.Allow() || lane.WriteTimed(data, received) != nil {
				s.Stats.Rejected.Add(1)
				return
			}
		}
	}()
	// Check authorization on every tick, including on quiet sockets. A
	// completed kernel write doesn't prove that the client is still reading.
	heartbeat := streamHeartbeat{idle: rand.IntN(idlePingTicks)}
	checks := phasedCheck(s.Interval, devicePhase(p.Account, p.Device), func() bool {
		if ctx.Err() != nil {
			return false
		}
		if !s.confirm(ctx, p, b, true) {
			if ctx.Err() == nil {
				s.Stats.RecheckFailed.Add(1)
			}
			stop()
			return false
		}
		if !heartbeat.due() {
			return true
		}
		ping, cancel := context.WithTimeout(ctx, 4*time.Second)
		err := conn.Ping(ping)
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				s.Stats.PingFailed.Add(1)
			}
			stop()
			return false
		}
		return true
	})
	defer checks.close()
	// Negotiated batches must keep the arrival time of each original fragment.
	var from pipe.Stamp
	var pending []pipe.Stamp
	if proto == BatchProtocol {
		pending = make([]pipe.Stamp, 0, batchFrames+1)
	}
	var watchdog socketWatchdog
	send := func(data []byte, count int) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		kind := websocket.MessageText
		if count > 1 {
			kind = websocket.MessageBinary
		}
		watchdog.arm(5*time.Second, stop)
		e := conn.Write(context.Background(), kind, data)
		if timedOut := !watchdog.disarm(); timedOut || e != nil {
			s.Stats.Drops.Add(1)
			if timedOut {
				s.Stats.WriteTimeouts.Add(1)
				return context.DeadlineExceeded
			}
			return e
		}
		end := pipe.Mark()
		heartbeat.sent.Store(true)
		if proto == BatchProtocol {
			for _, at := range pending[:count] {
				s.Stats.Down.Observe(at, end)
			}
			pending = pending[:copy(pending, pending[count:])]
		} else {
			s.Stats.Down.Observe(from, end)
		}
		s.Stats.Frames.Add(uint64(count))
		s.Stats.Writes.Add(1)
		s.Stats.Bytes.Add(uint64(len(data)))
		return nil
	}
	batch := batchWriter{send: send, borrow: true}
	var flush *time.Timer
	var armed time.Time
	defer func() {
		if flush != nil {
			flush.Stop()
		}
	}()
	for {
		var wake <-chan time.Time
		if !batch.until.IsZero() {
			remaining := time.Until(batch.until)
			if remaining <= 0 {
				if batch.flush() != nil {
					return
				}
				continue
			}
			if !armed.Equal(batch.until) {
				if flush == nil {
					flush = time.NewTimer(remaining)
				} else {
					flush.Reset(remaining)
				}
				armed = batch.until
			}
			wake = flush.C
		}
		f, at, err := lane.ReadUntil(ctx, wake)
		if ctx.Err() != nil {
			return
		}
		if errors.Is(err, context.DeadlineExceeded) && wake != nil {
			if batch.flush() != nil {
				return
			}
			continue
		}
		if err != nil {
			return
		}
		if f.Kind != wire.Kind_DATA {
			if f.Kind == wire.Kind_CLOSE {
				_ = batch.flush()
			}
			return
		}
		if proto == BatchProtocol {
			pending = append(pending, at)
			err = batch.push(time.Now(), f.Payload)
		} else {
			from = at
			err = send(f.Payload, 1)
		}
		if err != nil {
			return
		}
	}
}

const idlePingTicks = 3

// The writer records downstream activity. Only the serial periodic callback
// advances idle. Ping on the first check after data, before an unresponsive
// reader can accumulate three intervals of output in the transport buffers.
type streamHeartbeat struct {
	sent atomic.Bool
	idle int
}

func (h *streamHeartbeat) due() bool {
	h.idle++
	if h.sent.Swap(false) || h.idle >= idlePingTicks {
		h.idle = 0
		return true
	}
	return false
}

// Only the socket's single writer touches this timer. A failed Stop means
// the callback owns cancellation. The stream must then exit and never
// rearm a timer whose previous callback could still run.
type socketWatchdog struct {
	timer *time.Timer
}

func (w *socketWatchdog) arm(limit time.Duration, stop context.CancelFunc) {
	if w.timer == nil {
		w.timer = time.AfterFunc(limit, stop)
	} else {
		w.timer.Reset(limit)
	}
}

func (w *socketWatchdog) disarm() bool {
	return w.timer.Stop()
}
