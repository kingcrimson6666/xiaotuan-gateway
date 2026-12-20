package relay

import (
	"context"
	"errors"
	"net/http"
	"strings"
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
	defer s.mu.Unlock()
	for k, t := range s.tickets {
		if matches(t.owner) {
			delete(s.tickets, k)
		}
	}
	for sock := range s.sockets {
		if matches(sock.owner) {
			sock.stop()
		}
	}
}
func (s *Service) stream(w http.ResponseWriter, r *http.Request, l *pipe.Link, b access.Binding, p access.Person) {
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
	ctx, stop := context.WithDeadline(r.Context(), p.Expires)
	defer stop()
	sub := &socket{owner: p, stop: stop}
	s.mu.Lock()
	s.sockets[sub] = struct{}{}
	s.mu.Unlock()
	defer func() { s.mu.Lock(); delete(s.sockets, sub); s.mu.Unlock() }()
	lane, err := l.Open(p.Device, &wire.Frame{Kind: wire.Kind_OPEN, Method: "WS", Path: r.URL.RequestURI()})
	if err != nil {
		fail(w, 503, "channel_unavailable")
		return
	}
	defer lane.Close()
	wait, cancel := context.WithTimeout(ctx, 12*time.Second)
	ack, err := lane.Read(wait)
	cancel()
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
	defer conn.CloseNow()
	conn.SetReadLimit(maxSocketInput)
	s.Stats.Devices.Add(1)
	defer s.Stats.Devices.Add(-1)
	limiter := rate.NewLimiter(120, 240)
	go func() {
		defer stop()
		for {
			kind, src, err := conn.Reader(ctx)
			if err != nil || !native || kind != websocket.MessageText {
				return
			}
			data, err := readPayload(src)
			received := pipe.Mark()
			if err != nil {
				return
			}
			if !limiter.Allow() || lane.WriteTimed(data, received) != nil {
				s.Stats.Rejected.Add(1)
				return
			}
		}
	}()
	// The timer owns no parked goroutine or retained per-ping stack.
	checks := every(s.Interval, func() bool {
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
	send := func(data []byte, count int) error {
		deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		kind := websocket.MessageText
		if count > 1 {
			kind = websocket.MessageBinary
		}
		if e := conn.Write(deadline, kind, data); e != nil {
			s.Stats.Drops.Add(1)
			return e
		}
		end := pipe.Mark()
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
	batch := batchWriter{send: send}
	for {
		readCtx := ctx
		var release context.CancelFunc
		if !batch.until.IsZero() {
			if time.Until(batch.until) <= 0 {
				if batch.flush() != nil {
					return
				}
				continue
			}
			readCtx, release = context.WithDeadline(ctx, batch.until)
		}
		f, at, err := lane.ReadTimed(readCtx)
		if release != nil {
			release()
		}
		if ctx.Err() != nil {
			return
		}
		if errors.Is(err, context.DeadlineExceeded) && release != nil {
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
