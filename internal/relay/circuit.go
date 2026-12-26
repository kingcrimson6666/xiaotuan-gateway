package relay

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"personal-agent/platform/internal/pipe"
	"personal-agent/platform/internal/routes"
)

// Only the owner of a current registration makes a circuit decision, after
// routing and authorization. A failed native API cannot block revocations.
func (s *Service) admitUpstream(w http.ResponseWriter, path string, link *pipe.Link) (pipe.Attempt, bool) {
	var c *pipe.Circuit
	switch {
	case path == "/v1/security/controls":
		return pipe.Attempt{}, true
	case path == routes.Native:
		c = &link.NativeSocket
	case path == routes.Events:
		c = &link.EventsSocket
	case strings.HasPrefix(path, "/api/"):
		c = &link.NativeHTTP
	default:
		c = &link.ProductHTTP
	}
	a, wait := c.Begin(time.Now())
	if wait > 0 {
		s.Stats.CircuitRejected.Add(1)
		w.Header().Set("Retry-After", strconv.Itoa(int((wait+time.Second-1)/time.Second)))
		fail(w, http.StatusServiceUnavailable, "upstream_circuit_open")
		return pipe.Attempt{}, false
	}
	if a.Probe() {
		s.Stats.CircuitProbes.Add(1)
	}
	return a, true
}

// A request ending at its own authorization or client deadline contributes
// no failure. Only an independent backend timeout, an invalid response or a
// server error is evidence of backend illness. Never resubmit the request.
func (s *Service) finishUpstream(a *pipe.Attempt, ctx context.Context, expiry time.Time, status int32, err error) {
	result := pipe.Neutral
	now := time.Now()
	if ctx.Err() == nil && now.Before(expiry) {
		switch {
		case errors.Is(err, context.Canceled), errors.Is(err, pipe.ErrBusy), errors.Is(err, pipe.ErrOffline):
		case err != nil, status >= 500:
			result = pipe.Failed
		case status >= 200 && status < 400:
			result = pipe.Healthy
		}
	}
	switch a.Finish(result, now) {
	case pipe.Opened:
		s.Stats.CircuitOpens.Add(1)
	case pipe.Recovered:
		s.Stats.CircuitRecovered.Add(1)
	}
}
