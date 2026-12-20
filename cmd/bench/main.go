// Command bench drives only the synthetic echo connector over real TLS.
// It fails closed unless the expected loopback fixture responds.
package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"personal-agent/platform/internal/config"
	"personal-agent/platform/internal/relay"
)

type options struct {
	url, dir, mode         string
	n, size, workers, rate int
	hold                   time.Duration
	batched                bool
}
type summary struct {
	P50, P95, P99, Max int64
}

func distribution(v []int64) summary {
	if len(v) == 0 {
		return summary{}
	}
	slices.Sort(v)
	q := func(n int) int64 { return v[(n*len(v)+99)/100-1] }
	return summary{q(50), q(95), q(99), q(100)}
}

type report struct {
	Mode                                                                                                          string
	Batched                                                                                                       bool
	Size, Workers, RatePerWorker, Planned                                                                         int
	Connected, Sent, Delivered, Writes, Duplicates, Corrupt, OutOfOrder, Failed, Timeouts, Rejected, Missed, Late int64
	DurationSec, DeliveredPerSec                                                                                  float64
	RTTus, FirstUs, LastUs, ScheduleLagUs, HandshakeUs                                                            summary
}
type stream struct {
	opt                                                                                   *options
	id                                                                                    int
	client                                                                                *http.Client
	auth                                                                                  http.Header
	c                                                                                     *websocket.Conn
	started                                                                               time.Time
	stamps                                                                                []atomic.Int64
	lag, rt, first, last                                                                  []int64
	handshake                                                                             int64
	sent, failed, rejected, timeouts, delivered, writes, duplicates, corrupt, order, late atomic.Int64
}

var invalid = errors.New("benchmark requires a private authenticated lab echo")

func (s *stream) request(ctx context.Context, path string, body []byte) ([]byte, int) {
	method := "GET"
	if body != nil {
		method = "POST"
	}
	req, err := http.NewRequestWithContext(ctx, method, s.opt.url+path, bytes.NewReader(body))
	if err != nil {
		return nil, 0
	}
	req.Header = s.auth.Clone()
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, 0
	}
	defer resp.Body.Close()
	buf, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
	if err != nil {
		return nil, 0
	}
	return buf, resp.StatusCode
}
func (s *stream) connect(ctx context.Context) error {
	data, code := s.request(ctx, "/v1/assistant", nil)
	var obj struct{ Account, Device, Path string }
	if code != 200 || json.Unmarshal(data, &obj) != nil || obj.Account != "synthetic-a" || obj.Path != "/v1/assistant" ||
		(obj.Device != "desk-a" && obj.Device != "web-a") {
		return invalid
	}
	if s.opt.mode == "http" {
		return nil
	}
	protocols := []string{"hermes-gateway-v1"}
	if s.opt.batched {
		protocols = append(protocols, relay.BatchProtocol)
	}
	begin := time.Now()
	c, _, err := websocket.Dial(ctx, "wss"+s.opt.url[5:]+"/api/ws", &websocket.DialOptions{HTTPClient: s.client, HTTPHeader: s.auth, Subprotocols: protocols})
	if err != nil {
		return err
	}
	if c.Subprotocol() != protocols[len(protocols)-1] {
		c.CloseNow()
		return invalid
	}
	s.c = c
	s.handshake = time.Since(begin).Microseconds()
	return nil
}

// Every 50th frame is a non-batchable turn boundary. Padding is deterministic.
// Byte comparison includes the worker id, sequence number and padding.
func frame(worker, seq, size int) []byte {
	kind := "message.delta"
	if seq%50 == 49 {
		kind = "message.complete"
	}
	start := fmt.Sprintf(`{"jsonrpc":"2.0","method":"event","params":{"type":"%s","session_id":"s%d","seq":%d,"payload":{"text":"云","turn_id":"t%d","segment":0,"offset":%d}},"pad":"`, kind, worker, seq+1, seq/50, seq%50)
	return []byte(start + strings.Repeat("z", size-len(start)-2) + `"}`)
}
func (s *stream) accept(seq int, stamp int64) {
	us := (stamp - s.stamps[seq].Load()) / 1000
	s.rt[seq] = us
	s.delivered.Add(1)
}
func (s *stream) read(ctx context.Context, done chan<- struct{}) {
	defer close(done)
	next := 0
	seen := make([]bool, s.opt.n)
	for next < s.opt.n {
		typ, payload, err := s.c.Read(ctx)
		if err != nil {
			if ctx.Err() != nil {
				s.timeouts.Add(1)
			} else {
				s.failed.Add(1)
			}
			return
		}
		stamp := time.Since(s.started).Nanoseconds()
		s.writes.Add(1)
		if typ == websocket.MessageBinary && (!s.opt.batched || len(payload) > 32768) {
			s.corrupt.Add(1)
			return
		}
		for len(payload) > 0 {
			data := payload
			if typ == websocket.MessageBinary {
				if len(payload) < 4 {
					s.corrupt.Add(1)
					return
				}
				n := int(binary.BigEndian.Uint32(payload))
				if n < 1 || n > len(payload)-4 {
					s.corrupt.Add(1)
					return
				}
				data, payload = payload[4:4+n], payload[4+n:]
			} else {
				payload = nil
			}
			var f struct{ Params struct{ Seq int } }
			if json.Unmarshal(data, &f) != nil || f.Params.Seq < 1 || f.Params.Seq > s.opt.n {
				s.corrupt.Add(1)
				return
			}
			seq := f.Params.Seq - 1
			if seen[seq] {
				s.duplicates.Add(1)
				continue
			}
			if !bytes.Equal(data, frame(s.id, seq, s.opt.size)) {
				s.corrupt.Add(1)
				return
			}
			if seq != next {
				s.order.Add(1)
			}
			seen[seq] = true
			next++
			s.accept(seq, stamp)
		}
	}
}
func (s *stream) run(parent context.Context) {
	ctx, stop := context.WithCancel(parent)
	defer stop()
	if s.opt.mode == "idle" {
		closed := s.c.CloseRead(ctx)
		select {
		case <-time.After(s.opt.hold):
		case <-closed.Done():
			s.failed.Add(1)
		}
		return
	}
	done := make(chan struct{})
	if s.c != nil {
		go s.read(ctx, done)
	}
	var wg sync.WaitGroup
	window := make(chan struct{}, 16)
	for seq := range s.opt.n {
		scheduled := s.started.Add(time.Second * time.Duration(seq) / time.Duration(s.opt.rate))
		if wait := time.Until(scheduled); wait > 0 {
			select {
			case <-ctx.Done():
				s.timeouts.Add(1)
				break
			case <-time.After(wait):
			}
		}
		if ctx.Err() != nil {
			break
		}
		data := frame(s.id, seq, s.opt.size)
		now := time.Now()
		s.lag[seq] = now.Sub(scheduled).Microseconds()
		if now.Sub(scheduled) > time.Second/time.Duration(s.opt.rate) {
			s.late.Add(1)
		}
		s.stamps[seq].Store(now.Sub(s.started).Nanoseconds())
		if s.c != nil {
			if err := s.c.Write(ctx, websocket.MessageText, data); err != nil {
				s.failed.Add(1)
				stop()
				break
			}
			s.sent.Add(1)
		} else {
			select {
			case window <- struct{}{}:
				s.sent.Add(1)
				wg.Go(func() {
					defer func() { <-window }()
					c, cancel := context.WithTimeout(ctx, 5*time.Second)
					defer cancel()
					body, status := s.request(c, "/v1/requests", data)
					if status == 429 {
						s.rejected.Add(1)
						return
					}
					if status == 0 && c.Err() != nil {
						s.timeouts.Add(1)
						return
					}
					if status != 200 {
						s.failed.Add(1)
						return
					}
					if !bytes.Equal(body, data) {
						s.corrupt.Add(1)
						return
					}
					s.accept(seq, time.Since(s.started).Nanoseconds())
				})
			default:
				s.rejected.Add(1)
			}
		}
	}
	if s.c != nil {
		<-done
	} else {
		wg.Wait()
	}
}
func run(o options) (report, error) {
	r := report{Mode: o.mode, Workers: o.workers, RatePerWorker: o.rate, Planned: o.n * o.workers, Size: o.size, Batched: o.batched}
	u, e := url.Parse(o.url)
	if e != nil || u.Scheme != "https" || !config.Local(u.Host) || u.User != nil || "https://"+u.Host != o.url {
		return r, invalid
	}
	if (o.mode != "ws" && o.mode != "http" && o.mode != "idle") || o.n < 1 || o.n > 1000000 || o.size < 256 || o.size > 4096 || o.workers < 1 || o.workers > 88 ||
		o.rate < 1 || o.rate > 120 || o.n*o.workers > 2000000 || o.hold < time.Second || o.hold > 10*time.Minute || o.batched && o.mode != "ws" {
		return r, invalid
	}
	if o.mode == "idle" {
		o.n = 0
		r.Planned = 0
		r.RatePerWorker = 0
		r.Size = 0
	}
	data, err := os.ReadFile(filepath.Join(o.dir, "root.crt"))
	pool := x509.NewCertPool()
	if err != nil || !pool.AppendCertsFromPEM(data) {
		return r, invalid
	}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}, MaxIdleConnsPerHost: 16, DisableCompression: true}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer client.CloseIdleConnections()
	all := make([]*stream, o.workers)
	var handshake, rt, first, last, lag []int64
	for i := range all {
		d := []string{"desk-a.token", "web-a.token"}[i%2]
		token, err := os.ReadFile(filepath.Join(o.dir, d))
		if err != nil {
			return r, invalid
		}
		s := &stream{opt: &o, id: i, client: client, auth: http.Header{"Authorization": []string{"Bearer " + strings.TrimSpace(string(token))}},
			stamps: make([]atomic.Int64, o.n), lag: make([]int64, o.n), rt: make([]int64, o.n)}
		for j := range s.rt {
			s.rt[j] = -1
		}
		dial, stop := context.WithTimeout(context.Background(), 5*time.Second)
		err = s.connect(dial)
		stop()
		if err != nil {
			return r, invalid
		}
		if s.c != nil {
			defer s.c.CloseNow()
			r.Connected++
			handshake = append(handshake, s.handshake)
		}
		all[i] = s
	}
	duration := time.Second * time.Duration(o.n) / time.Duration(o.rate)
	if o.mode == "idle" {
		duration = o.hold
	}
	ctx, stop := context.WithTimeout(context.Background(), duration+6*time.Second)
	defer stop()
	var wg sync.WaitGroup
	start := time.Now()
	for _, s := range all {
		s.started = start
		wg.Go(func() { s.run(ctx) })
	}
	wg.Wait()
	r.DurationSec = max(time.Since(start), duration).Seconds()
	for _, s := range all {
		r.Sent += s.sent.Load()
		r.Delivered += s.delivered.Load()
		r.Failed += s.failed.Load()
		r.Rejected += s.rejected.Load()
		r.Timeouts += s.timeouts.Load()
		r.Writes += s.writes.Load()
		r.Late += s.late.Load()
		r.Duplicates += s.duplicates.Load()
		r.Corrupt += s.corrupt.Load()
		r.OutOfOrder += s.order.Load()
		for seq, us := range s.rt {
			if s.stamps[seq].Load() > 0 {
				lag = append(lag, s.lag[seq])
			}
			if us < 0 {
				continue
			}
			rt = append(rt, us)
			if seq%50 == 0 {
				first = append(first, us)
			}
			if seq%50 == 48 {
				last = append(last, us)
			}
		}
	}
	r.DeliveredPerSec = math.Round(100*float64(r.Delivered)/r.DurationSec) / 100
	r.Missed = int64(r.Planned) - r.Delivered
	r.HandshakeUs = distribution(handshake)
	r.RTTus = distribution(rt)
	r.FirstUs = distribution(first)
	r.LastUs = distribution(last)
	r.ScheduleLagUs = distribution(lag)
	if r.Missed != 0 || r.Timeouts+r.Failed+r.Duplicates+r.Corrupt+r.OutOfOrder+r.Rejected > 0 {
		return r, errors.New("benchmark mismatch")
	}
	return r, nil
}
func main() {
	var o options
	flag.StringVar(&o.url, "origin", "https://127.0.0.1:26843", "private loopback echo origin")
	flag.StringVar(&o.dir, "client", "", "client directory from lab")
	flag.StringVar(&o.mode, "mode", "ws", "ws, http, idle")
	flag.BoolVar(&o.batched, "batch", false, "offer negotiated native batches")
	flag.IntVar(&o.n, "n", 150, "frames per worker")
	flag.IntVar(&o.size, "size", 256, "application bytes per frame")
	flag.IntVar(&o.workers, "workers", 2, "parallel workers per lab account")
	flag.IntVar(&o.rate, "rate", 50, "scheduled sends per second per worker")
	flag.DurationVar(&o.hold, "hold", 5*time.Second, "idle hold duration")
	flag.Parse()
	r, err := run(o)
	_ = json.NewEncoder(os.Stdout).Encode(r)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
