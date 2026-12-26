// Package relay is the platform side of the reverse tunnel.
package relay

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"personal-agent/platform/internal/access"
	"personal-agent/platform/internal/pipe"
	"personal-agent/platform/wire"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type Lease interface {
	Refresh(context.Context) bool
	Release(context.Context)
}
type Cluster interface {
	Claim(context.Context, access.Binding, *pipe.Link) (Lease, error)
	// Proxy returns true if it handled the request or could not prove ownership.
	Proxy(http.ResponseWriter, *http.Request, access.Binding, *pipe.Link, access.Person) bool
	Imported(*http.Request) (access.Person, bool)
	IssueTicket(context.Context, access.Person, string) (string, error)
	TakeTicket(context.Context, string, string) (access.Person, error)
	Metrics(http.ResponseWriter)
}

type Service struct {
	wire.UnimplementedTunnelServer
	Directory        access.Directory
	Registry         *pipe.Registry
	Verifier         access.Verifier
	Cluster          Cluster
	Interval         time.Duration
	Stats            Metrics
	draining         atomic.Bool
	probes           chan struct{}
	controls         chan struct{}
	controlLimits    limits
	mu               sync.Mutex
	tickets          map[string]ticket
	nextTicketExpiry time.Time // lower bound, guarded by mu
	sockets          map[string]map[*socket]struct{}
	limits           limits
	Slots            chan struct{}
	Streams          chan struct{}
	Budget           *pipe.Budget
}

// Stream slots bound admitted and opening WSS lanes per process. The
// deployment's queue budget, HTTP slots and per-machine limits are separate.
const (
	DefaultStreamLimit = 16384
	MaxStreamLimit     = 24576
)

func New(d access.Directory, v access.Verifier) *Service {
	return newService(d, v, DefaultStreamLimit)
}

// NewWithStreamLimit accepts the legacy zero value as the original default.
// This is a startup setting; never swap the semaphore underneath a live lane.
func NewWithStreamLimit(d access.Directory, v access.Verifier, limit int) (*Service, error) {
	if limit < 0 || limit > MaxStreamLimit {
		return nil, errors.New("stream_limit is outside the permitted range")
	}
	if limit == 0 {
		return New(d, v), nil
	}
	return newService(d, v, limit), nil
}

func newService(d access.Directory, v access.Verifier, slots int) *Service {
	return &Service{Directory: d, Verifier: v, Registry: pipe.NewRegistry(), Interval: 4 * time.Second,
		probes: make(chan struct{}, 4), controls: make(chan struct{}, 64),
		Streams: make(chan struct{}, slots), Budget: pipe.NewBudget(128<<20, nil),
		tickets: make(map[string]ticket), sockets: make(map[string]map[*socket]struct{}), Slots: make(chan struct{}, 4096)}
}
func (s *Service) GRPC(cfg *tls.Config) *grpc.Server {
	if cfg.ClientAuth != tls.RequireAndVerifyClientCert || cfg.ClientCAs == nil {
		panic("tunnel needs a client CA")
	}
	g := grpc.NewServer(grpc.Creds(credentials.NewTLS(cfg)), grpc.MaxRecvMsgSize(pipe.MaxFrame), grpc.MaxSendMsgSize(pipe.MaxFrame), grpc.MaxConcurrentStreams(1),
		// Most tunnel traffic is small control messages and streamed text.
		// This only changes the syscall read buffer, not frame or flow limits.
		grpc.ReadBufferSize(4096),
		grpc.KeepaliveParams(keepalive.ServerParameters{MaxConnectionIdle: 30 * time.Second, Time: 40 * time.Second, Timeout: 10 * time.Second}))
	wire.RegisterTunnelServer(g, s)
	return g
}
func (s *Service) Connect(stream wire.Tunnel_ConnectServer) error {
	if s.draining.Load() {
		return status.Error(codes.Unavailable, "gateway draining")
	}
	ctx := stream.Context()
	p, ok := peer.FromContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "client certificate required")
	}
	auth, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(auth.State.VerifiedChains) == 0 {
		return status.Error(codes.Unauthenticated, "unverified identity")
	}
	leaf := auth.State.VerifiedChains[0][0]
	if len(leaf.DNSNames) != 1 {
		return status.Error(codes.Unauthenticated, "invalid identity")
	}
	x, ok := strings.CutSuffix(leaf.DNSNames[0], ".agent.internal")
	if !ok || !access.Instance(x) {
		return status.Error(codes.Unauthenticated, "unknown identity")
	}
	hello := make(chan *wire.Frame, 1)
	go func() {
		f, e := stream.Recv()
		if e != nil {
			f = nil
		}
		hello <- f
	}()
	timer := time.NewTimer(6 * time.Second)
	defer timer.Stop()
	var h *wire.Frame
	select {
	case h = <-hello:
	case <-timer.C:
		return status.Error(codes.DeadlineExceeded, "hello timeout")
	case <-ctx.Done():
		return ctx.Err()
	}
	if h == nil || h.Kind != wire.Kind_HELLO || h.Version != pipe.Version || h.Instance != x || h.Id != 0 {
		return status.Error(codes.FailedPrecondition, "invalid hello")
	}
	b, err := s.Directory.Owner(ctx, x)
	if err != nil || h.Account != b.Account || b.Instance != x {
		return status.Error(codes.PermissionDenied, "not bound")
	}
	l := pipe.NewLimitedLink(b.Account, x, b.Generation, s.Budget)
	l.ObserveUplink(&s.Stats.Up)
	var lease Lease
	if s.Cluster != nil {
		lease, err = s.Cluster.Claim(ctx, b, l)
		if err != nil {
			return status.Error(codes.Unavailable, "registration unavailable")
		}
		defer func() {
			c, stop := context.WithTimeout(context.Background(), time.Second)
			defer stop()
			lease.Release(c)
		}()
	}
	s.mu.Lock()
	if s.draining.Load() {
		s.mu.Unlock()
		l.Stop()
		return status.Error(codes.Unavailable, "gateway draining")
	}
	s.Registry.Put(l)
	s.mu.Unlock()
	defer s.Registry.Remove(l)
	if err = stream.Send(&wire.Frame{Kind: wire.Kind_READY, Version: pipe.Version, Instance: x, Account: b.Account}); err != nil {
		return err
	}
	s.Stats.Registrations.Add(1)
	err = l.Serve(stream, s.Interval, func(ctx context.Context) bool {
		c, stop := context.WithTimeout(ctx, 2*time.Second)
		defer stop()
		matched := false
		if d, ok := s.Directory.(interface {
			ConfirmOwner(context.Context, access.Binding) bool
		}); ok {
			matched = d.ConfirmOwner(c, b)
		} else {
			current, err := s.Directory.Owner(c, x)
			matched = err == nil && current == b
		}
		if !matched {
			if ctx.Err() == nil {
				s.Stats.OwnerFailed.Add(1)
			}
			return false
		}
		return time.Now().Before(leaf.NotAfter) && (lease == nil || lease.Refresh(c))
	})
	if errors.Is(err, io.EOF) || errors.Is(err, context.Canceled) {
		return nil
	}
	return status.Error(codes.Unavailable, "reconnect")
}

type Metrics struct {
	IngressPaced, IngressDelayNS, IngressPerSec                            atomic.Uint64
	CircuitOpens, CircuitProbes, CircuitRecovered, CircuitRejected         atomic.Uint64
	WriteTimeouts                                                          atomic.Uint64
	RecheckFailed, PingFailed, OwnerFailed                                 atomic.Uint64
	Up, Down                                                               pipe.Latency
	Cancelled, TimedOut, Disconnected, PermissionChanged                   atomic.Uint64
	Frames, Writes, UpstreamNS                                             atomic.Uint64
	Registrations, Commands, Responses, Rejected, Drops, Reconnects, Bytes atomic.Uint64
	Devices                                                                atomic.Int64
	Latency                                                                [10]atomic.Uint64
}
