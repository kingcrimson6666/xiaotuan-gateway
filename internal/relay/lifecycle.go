package relay

import (
	"context"
	"net/http"
	"time"

	"personal-agent/platform/internal/access"
)

// BeginDrain closes admission before the listeners stop. Existing calls may
// still need a connector and its lease until their response is committed.
func (s *Service) BeginDrain() {
	s.mu.Lock()
	s.draining.Store(true)
	s.mu.Unlock()
}

func (s *Service) refuseDraining(w http.ResponseWriter) bool {
	if !s.draining.Load() {
		return false
	}
	w.Header().Set("Retry-After", "1")
	fail(w, http.StatusServiceUnavailable, "gateway_draining")
	return true
}

// Track upgraded connections on either side of a one-hop handoff. net/http
// Shutdown alone cannot close hijacked WebSockets.
func (s *Service) track(ctx context.Context, p access.Person) *socket {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.draining.Load() {
		return nil
	}
	ctx, stop := context.WithDeadline(ctx, p.Expires)
	sub := &socket{owner: p, ctx: ctx, stop: stop}
	if s.sockets[p.Account] == nil {
		s.sockets[p.Account] = make(map[*socket]struct{})
	}
	s.sockets[p.Account][sub] = struct{}{}
	return sub
}

func (s *Service) release(sub *socket) {
	sub.stop()
	s.mu.Lock()
	group := s.sockets[sub.owner.Account]
	delete(group, sub)
	if len(group) == 0 {
		delete(s.sockets, sub.owner.Account)
	}
	s.mu.Unlock()
}

func (s *Service) CloseStreams() {
	s.BeginDrain()
	s.mu.Lock()
	pending := make([]*socket, 0, len(s.Streams))
	for _, group := range s.sockets {
		for sub := range group {
			pending = append(pending, sub)
		}
	}
	s.mu.Unlock()
	for _, sub := range pending {
		sub.stop()
	}
}

// Ready is mounted on the local admin listener. No client, route or
// dependency details leave the process in a probe response.
func (s *Service) Ready(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if s.refuseDraining(w) {
		return
	}
	select {
	case s.probes <- struct{}{}:
		defer func() { <-s.probes }()
	default:
		fail(w, http.StatusServiceUnavailable, "probe_busy")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 750*time.Millisecond)
	defer cancel()
	for _, dependency := range []any{s.Directory, s.Cluster} {
		if p, ok := dependency.(interface{ PingContext(context.Context) error }); ok && p.PingContext(ctx) != nil {
			fail(w, http.StatusServiceUnavailable, "not_ready")
			return
		}
	}
	if ctx.Err() != nil || s.Directory == nil {
		fail(w, http.StatusServiceUnavailable, "not_ready")
		return
	}
	if !s.refuseDraining(w) {
		w.WriteHeader(http.StatusOK)
	}
}
