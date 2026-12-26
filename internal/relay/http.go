package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"hash/maphash"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-chi/chi/v5"
	"golang.org/x/time/rate"
	"personal-agent/platform/internal/access"
	"personal-agent/platform/internal/pipe"
	"personal-agent/platform/internal/routes"
	"personal-agent/platform/wire"
)

type bucket struct {
	lim  *rate.Limiter
	last time.Time
}
type limits struct {
	shards [64]limitShard
	active atomic.Int64
}
type limitShard struct {
	sync.Mutex
	table   map[string]*bucket
	cleanup time.Time
}

var limitSeed = maphash.MakeSeed()

// Sweep only the touched shard. Keep one hard limit across shards, including
// during concurrent cold admissions. Existing buckets remain usable at cap.
func (pool *limits) allow(key string, perSec, burst int) bool {
	l := &pool.shards[maphash.String(limitSeed, key)%uint64(len(pool.shards))]
	l.Lock()
	defer l.Unlock()
	now := time.Now()
	if l.table == nil {
		l.table = make(map[string]*bucket)
	}
	if now.After(l.cleanup) {
		l.cleanup = now.Add(time.Minute)
		for k, b := range l.table {
			if now.Sub(b.last) > 2*time.Minute {
				delete(l.table, k)
				pool.active.Add(-1)
			}
		}
	}
	b := l.table[key]
	if b == nil {
		if pool.active.Add(1) > 100000 {
			pool.active.Add(-1)
			return false
		}
		b = &bucket{lim: rate.NewLimiter(rate.Limit(perSec), burst)}
		l.table[key] = b
	}
	b.last = now
	return b.lim.AllowN(now, 1)
}
func answer(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func fail(w http.ResponseWriter, status int, code string) {
	answer(w, status, map[string]string{"error": code})
}
func deny(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, access.ErrDenied):
		fail(w, 403, "forbidden")
	case errors.Is(err, access.ErrConflict):
		fail(w, 409, "binding_conflict")
	default:
		fail(w, 503, "identity_unavailable")
	}
}
func readBody(w http.ResponseWriter, r *http.Request, v any) error {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2048))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if dec.Decode(new(any)) != io.EOF {
		return pipe.ErrProtocol
	}
	return nil
}
func (s *Service) Handler() http.Handler {
	router := chi.NewRouter()
	router.Get("/healthz", func(w http.ResponseWriter, r *http.Request) { answer(w, 200, map[string]int{"version": pipe.Version}) })
	router.Handle("/*", http.HandlerFunc(s.incoming))
	return router
}
func (s *Service) incoming(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if s.refuseDraining(w) {
		return
	}
	if r.TLS == nil || r.URL.RawPath != "" || r.URL.IsAbs() || r.RequestURI != r.URL.RequestURI() {
		fail(w, 400, "invalid_transport")
		return
	}
	if origin := r.Header.Get("Origin"); len(r.Header.Values("Origin")) > 1 || origin != "" && origin != "https://"+r.Host {
		fail(w, 403, "invalid_origin")
		return
	}
	if r.ContentLength > pipe.MaxInput {
		fail(w, 413, "too_large")
		return
	}
	path := r.URL.Path
	streaming := path == routes.Native || path == routes.Events
	if streaming && r.Method != "GET" {
		fail(w, 405, "method")
		return
	}
	slots := s.Slots
	buckets := &s.limits
	control := r.Method == http.MethodPost && (path == "/v1/gateway/revoke" || path == "/v1/gateway/unbind" || path == "/v1/security/controls")
	if streaming {
		slots = s.Streams
	} else if control {
		slots = s.controls
		buckets = &s.controlLimits
	}
	select {
	case slots <- struct{}{}:
		defer func() { <-slots }()
	default:
		s.Stats.Rejected.Add(1)
		fail(w, 429, "busy")
		return
	}
	// Only the private listener can inject an authenticated handoff context.
	if len(r.Header.Values("X-Pa-Handoff")) > 0 || len(r.Header.Values("Authorization")) > 1 {
		fail(w, 403, "forbidden")
		return
	}
	if streaming || control || strings.HasPrefix(path, "/v1/gateway/") {
		// Never key anonymous admission on an untrusted forwarding header.
		ip, _, err := net.SplitHostPort(r.RemoteAddr)
		if err == nil && !buckets.allow("preauth/"+ip, 300, 600) {
			s.Stats.Rejected.Add(1)
			fail(w, 429, "busy")
			return
		}
	}
	p, err := s.authenticate(r)
	if err != nil {
		fail(w, 401, "invalid_credentials")
		return
	}
	if !buckets.allow("device/"+p.Account+"/"+p.Device, 120, 240) ||
		!buckets.allow("account/"+p.Account, 360, 720) {
		s.Stats.Rejected.Add(1)
		fail(w, 429, "rate_limited")
		return
	}
	ctx := r.Context()
	if strings.HasPrefix(path, "/v1/gateway/") && path != routes.Describe {
		if err = s.Directory.Check(ctx, p); err != nil {
			deny(w, err)
			return
		}
		s.manage(w, r, p)
		return
	}
	// Bound the wait for a database connection as well as the query. A
	// saturated pool must not absorb the entire request deadline.
	lookup, done := context.WithTimeout(ctx, 2*time.Second)
	binding, ok, err := s.routeFor(lookup, p)
	done()
	if err != nil {
		deny(w, err)
		return
	}
	if !ok {
		fail(w, 409, "not_bound")
		return
	}
	var body []byte
	if streaming {
		if !routes.Allowed("WS", r.URL.RequestURI(), nil) || r.ContentLength != 0 ||
			!strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			fail(w, 400, "invalid_stream")
			return
		}
	} else {
		body, err = io.ReadAll(http.MaxBytesReader(w, r.Body, pipe.MaxInput))
		if err != nil {
			fail(w, 413, "too_large")
			return
		}
		if !routes.Allowed(r.Method, r.URL.RequestURI(), body) {
			fail(w, 403, "unsupported_product_operation")
			return
		}
		if len(body) == 0 {
			r.Body = http.NoBody
		} else {
			r.Body = io.NopCloser(bytes.NewReader(body))
		}
		r.ContentLength = int64(len(body))
		r.TransferEncoding = nil
	}
	if ctx.Err() != nil {
		return
	}
	if !p.Expires.After(time.Now()) {
		fail(w, 401, "invalid_credentials")
		return
	}
	var sub *socket
	if streaming {
		sub = s.track(ctx, p)
		if sub == nil {
			s.refuseDraining(w)
			return
		}
		defer s.release(sub)
		if s.Cluster != nil {
			r = r.WithContext(sub.ctx)
		}
	}
	link := s.Registry.Get(p.Account)
	if s.Cluster != nil && s.Cluster.Proxy(w, r, binding, link, p) {
		return
	}
	if link == nil || link.Instance != binding.Instance || link.Generation != binding.Generation {
		fail(w, 503, "agent_offline")
		return
	}
	if streaming {
		s.stream(w, r, link, binding, sub)
		return
	}
	attempt, ok := s.admitUpstream(w, path, link)
	if !ok {
		return
	}
	trace := access.Secret()[:22]
	w.Header().Set("X-Request-ID", trace)
	start := time.Now()
	deadline := min(31*time.Second, time.Until(p.Expires))
	callCtx, cancel := context.WithTimeout(ctx, deadline)
	defer cancel()
	s.Stats.Commands.Add(1)
	reply, err := link.Call(callCtx, p.Device, &wire.Frame{Method: r.Method, Path: r.URL.RequestURI(), Payload: body, TraceId: trace})
	s.Stats.observe(time.Since(start))
	if err != nil {
		s.finishUpstream(&attempt, ctx, p.Expires, 0, err)
		if ctx.Err() == context.Canceled {
			s.Stats.Cancelled.Add(1)
			return
		}
		if errors.Is(err, pipe.ErrBusy) {
			s.Stats.Rejected.Add(1)
			fail(w, 429, "busy")
			return
		}
		s.Stats.Drops.Add(1)
		if errors.Is(err, context.DeadlineExceeded) {
			s.Stats.TimedOut.Add(1)
		}
		if errors.Is(err, pipe.ErrOffline) {
			s.Stats.Disconnected.Add(1)
		}
		fail(w, 504, "result_unknown")
		return
	}
	if !json.Valid(reply.Payload) {
		s.finishUpstream(&attempt, ctx, p.Expires, 0, pipe.ErrProtocol)
		fail(w, 502, "bad_response")
		return
	}
	if !s.valid(ctx, p, binding) {
		s.finishUpstream(&attempt, ctx, p.Expires, 0, nil)
		if ctx.Err() == context.Canceled {
			s.Stats.Cancelled.Add(1)
			return
		}
		s.Stats.PermissionChanged.Add(1)
		fail(w, 403, "authorization_changed")
		return
	}
	s.finishUpstream(&attempt, ctx, p.Expires, reply.Status, nil)
	if path == "/v1/security/controls" && r.Method == "POST" && reply.Status == http.StatusOK {
		if err := s.finishMobileRevocation(ctx, p, body, reply.Payload); err != nil {
			fail(w, http.StatusServiceUnavailable, "device_revocation_incomplete")
			return
		}
	}
	s.Stats.Responses.Add(1)
	s.Stats.Bytes.Add(uint64(len(reply.Payload)))
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(int(reply.Status))
	_, _ = w.Write(reply.Payload)
}
func (s *Service) valid(ctx context.Context, p access.Person, b access.Binding) bool {
	return s.confirm(ctx, p, b, false)
}
func (s *Service) confirm(ctx context.Context, p access.Person, b access.Binding, scheduled bool) bool {
	c, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if v, ok := s.Directory.(interface {
		Confirm(context.Context, access.Person, access.Binding, bool) bool
	}); ok {
		return v.Confirm(c, p, b, scheduled)
	}
	if time.Now().After(p.Expires) || s.Directory.Check(c, p) != nil {
		return false
	}
	current, err := s.Directory.Bound(c, p.Account)
	return err == nil && current == b
}
func (s *Service) manage(w http.ResponseWriter, r *http.Request, p access.Person) {
	if r.URL.RawQuery != "" {
		fail(w, 400, "invalid_query")
		return
	}
	ctx := r.Context()
	switch r.Method + " " + r.URL.Path {
	case "GET /v1/gateway/me":
		b, err := s.Directory.Bound(ctx, p.Account)
		if err != nil && !errors.Is(err, access.ErrDenied) {
			deny(w, err)
			return
		}
		answer(w, 200, map[string]any{"account": p.Account, "device": p.Device, "binding": b, "expires": p.Expires})
	case "POST /v1/gateway/tickets":
		var in struct {
			Purpose string `json:"purpose"`
		}
		if readBody(w, r, &in) != nil || (in.Purpose != "interactive" && in.Purpose != "native-http") {
			fail(w, 400, "invalid_purpose")
			return
		}
		if s.Cluster != nil {
			token, err := s.Cluster.IssueTicket(ctx, p, in.Purpose)
			if err != nil {
				fail(w, 503, "route_unavailable")
				return
			}
			answer(w, 201, map[string]string{"ticket": token})
			return
		}
		token, ok := s.issue(p, in.Purpose)
		if !ok {
			fail(w, 429, "busy")
			return
		}
		answer(w, 201, map[string]string{"ticket": token})
	case "POST /v1/gateway/pair":
		var in struct {
			Code string `json:"code"`
		}
		if readBody(w, r, &in) != nil {
			fail(w, 400, "invalid_pairing")
			return
		}
		if !s.limits.allow("pair/"+p.Account, 1, 4) {
			fail(w, 429, "rate_limited")
			return
		}
		b, err := s.Directory.Pair(ctx, p, in.Code)
		if err != nil {
			deny(w, err)
			return
		}
		answer(w, 201, b)
	case "POST /v1/gateway/unbind":
		var in struct {
			Generation uint64 `json:"generation"`
		}
		if readBody(w, r, &in) != nil || in.Generation == 0 {
			fail(w, 400, "invalid_generation")
			return
		}
		if err := s.Directory.Unbind(ctx, p, in.Generation); err != nil {
			deny(w, err)
			return
		}
		if l := s.Registry.Get(p.Account); l != nil && l.Generation == in.Generation {
			s.Registry.Remove(l)
		}
		s.disconnect(p.Account, "")
		answer(w, 200, map[string]bool{"unbound": true})
	case "POST /v1/gateway/revoke":
		var in struct {
			Device string `json:"device"`
		}
		if readBody(w, r, &in) != nil || !access.Name(in.Device) {
			fail(w, 400, "invalid_device")
			return
		}
		if err := s.Directory.Revoke(ctx, p, in.Device); err != nil {
			deny(w, err)
			return
		}
		s.disconnect(p.Account, in.Device)
		answer(w, 200, map[string]bool{"revoked": true})
	default:
		fail(w, 404, "not_found")
	}
}

func (s *Service) routeFor(ctx context.Context, p access.Person) (access.Binding, bool, error) {
	if store, ok := s.Directory.(*access.MySQL); ok {
		return store.RouteFor(ctx, p)
	}
	if e := s.Directory.Check(ctx, p); e != nil {
		return access.Binding{}, false, e
	}
	b, e := s.Directory.Bound(ctx, p.Account)
	if errors.Is(e, access.ErrDenied) {
		return access.Binding{}, false, nil
	}
	return b, e == nil, e
}
