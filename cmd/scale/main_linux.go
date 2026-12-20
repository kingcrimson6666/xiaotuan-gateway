package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"personal-agent/platform/internal/relay"
)

type options struct {
	StreamLimit                                                           int
	Cycles                                                                int
	Mixed, Merge, Slow                                                    bool
	Fault                                                                 string
	Gateway, GatewayMem, Label, Mode                                      string
	Accounts, Devices, Active, Rate, Seconds, Warm, Size, DialRate, Procs int
	Peers, TunnelSeconds, GC                                              int
	Reference, Split                                                      bool
	MySQL, Profile                                                        bool
	FloorKiB                                                              int64
}
type result struct {
	Endurance                                                                                                *endurance
	Mix                                                                                                      *mixed
	Fault                                                                                                    *faultReport
	AdmissionFailures                                                                                        map[string]int64
	RTT, Schedule, SendLag, Handshake                                                                        []bin
	Clock, Started, Platform, Go, GatewaySHA, DriverSHA, MySQLVersion                                        string
	Config                                                                                                   options
	Start, Tunnels, Before, After, Drain                                                                     snapshot
	Ready, Connected, DialFailed, Limited, FinalProbes, ProbeFailed, Disconnections, IdentityErrors, Reopens int64
	ConnectSec, ReadyRate                                                                                    float64
	HandshakeUS                                                                                              quantiles
	Warmup, Measured                                                                                         traffic
	Begin, End, Changes, Released                                                                            metrics
	Trace                                                                                                    []sample
	IdleTunnels                                                                                              []int64
	SteadyRSS, MySQLSelects                                                                                  int64
	MissedSamples                                                                                            int
	ResourceStop, Drained, Integrity, Paced                                                                  bool
	Error                                                                                                    string
}

func (s *sandbox) profile(start time.Time) {
	s.capture(start, "/debug/pprof/profile?seconds=4", "")
	if s.ctx.Err() == nil {
		s.capture(time.Now().Add(-time.Second), "/debug/pprof/heap?gc=1", ".heap")
	}
}
func (s *sandbox) capture(start time.Time, path, suffix string) {
	if d := os.Getenv("PA_PERF_PROFILE"); d != "" {
		if wait := time.Until(start.Add(time.Second)); wait > 0 {
			time.Sleep(wait)
		}
		req, _ := http.NewRequestWithContext(s.ctx, "GET", s.admin+path, nil)
		c := &http.Client{Timeout: 7 * time.Second, Transport: &http.Transport{}}
		resp, err := c.Do(req)
		if err != nil {
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode == 200 {
			f, e := os.OpenFile(filepath.Clean(d)+suffix, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
			if e == nil {
				defer f.Close()
				_, _ = io.Copy(f, io.LimitReader(resp.Body, 16<<20))
			}
		}
		c.CloseIdleConnections()
	}
}
func execute(o options, r *result) {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	life := 13 * time.Minute
	if o.Cycles != 0 {
		life += time.Duration(o.Cycles*o.Seconds) * time.Second
	}
	parent, done := context.WithTimeout(ctx, life)
	defer done()
	var s sandbox
	defer s.close()
	s.start(parent, o, r)
	time.Sleep(250 * time.Millisecond)
	basis := rawNow()
	for i := range o.TunnelSeconds {
		if rawSleep(s.ctx, basis.Add(time.Duration(i+1)*time.Second)) {
			v := readResources(s.pid)
			r.IdleTunnels = append(r.IdleTunnels, v.RssKiB)
			if v.AvailableKiB < o.FloorKiB || v.OOM > r.Start.OOM {
				r.ResourceStop = true
				r.Error = "tunnel resource limit"
				return
			}
		} else {
			r.Error = "tunnels interrupted"
			return
		}
	}
	r.Tunnels = readResources(s.pid)
	if len(r.IdleTunnels) > 0 {
		r.Tunnels.RssKiB = median(r.IdleTunnels)
	}
	var c counters
	s.openAll(o, &c, r)
	r.Handshake = c.latency.points()
	captureFailure := func() {
		r.End = s.scrape()
		r.After = readResources(s.pid)
		r.ProbeFailed = c.probeFailed.Load()
		r.Disconnections = c.disconnected.Load()
		r.IdentityErrors = s.guards.Load() + c.corrupt.Load()
		for _, n := range s.nodes {
			r.Reopens += int64(n.Sessions.Load()) - 1
		}
		if r.Begin != nil {
			r.Changes = diff(r.Begin, r.End)
		}
		s.disconnectAll(&c)
	}
	if r.Ready != int64(len(s.jobs)*2) {
		r.Error = "incomplete admission"
		captureFailure()
		return
	}
	if o.Fault != "" {
		s.runFault(o, r, &c)
		return
	}
	if o.Mixed {
		s.mixedLoad(o, r, &c)
		return
	}
	if o.Warm > 0 {
		r.Begin = s.scrape()
		r.Before = readResources(s.pid)
		l := newLoad(o, true)
		s.drive(l, o.Mode)
		r.Warmup = l.result()
		if !r.Warmup.clean() {
			r.Error = "incomplete warmup"
			captureFailure()
			return
		}
	}
	r.Before = readResources(s.pid)
	r.Begin = s.scrape()
	if o.Cycles != 0 {
		s.soak(o, r, &c)
		return
	}
	sqlBefore := s.dbStatus()
	l := newLoad(o, false)
	stop := s.monitor(s.ctx, o, r, l)
	var wg sync.WaitGroup
	if o.Profile {
		wg.Go(func() { s.profile(time.Now()) })
	}
	s.drive(l, o.Mode)
	stop()
	wg.Wait()
	r.Measured = l.result()
	r.RTT = l.response.points()
	r.Schedule = l.scheduled.points()
	r.SendLag = l.lag.points()
	var mem []int64
	for _, v := range r.Trace {
		mem = append(mem, v.RSSKiB)
	}
	if len(mem) > 60 {
		mem = mem[len(mem)-60:]
	}
	r.SteadyRSS = median(mem)
	if s.ctx.Err() != nil {
		r.Error = "context stopped"
		return
	}
	r.MySQLSelects = s.dbStatus() - sqlBefore
	r.After = readResources(s.pid)
	r.End = s.scrape()
	r.Changes = diff(r.Begin, r.End)
	if c.disconnected.Load() != 0 || s.ctx.Err() != nil {
		r.Error = "disconnected during sample"
		captureFailure()
		return
	}
	s.finalProbes(&c, r)
	r.ProbeFailed = c.probeFailed.Load()
	r.Disconnections = c.disconnected.Load()
	r.IdentityErrors = s.guards.Load() + c.corrupt.Load()
	for _, n := range s.nodes {
		r.Reopens += int64(n.Sessions.Load()) - 1
	}
	s.drain(&c, r)
	r.Paced = r.Measured.Late*1000 <= r.Measured.Planned
	r.Integrity = r.Measured.clean() && r.Ready == r.FinalProbes && r.ProbeFailed+r.Disconnections+r.IdentityErrors+r.Reopens == 0 && r.Drained && r.MissedSamples == 0
	for _, v := range []metrics{r.Begin, r.End, r.Released} {
		if v["ag_agents"] != int64(o.Accounts) || v["ag_drops_total"]+v["ag_rejections_total"]+v["ag_queue_rejections_total"]+v["ag_timeouts_total"] != 0 {
			r.Integrity = false
		}
	}
	for _, v := range []metrics{r.Begin, r.End} {
		if v["ag_devices"] != r.Ready {
			r.Integrity = false
		}
	}
	for _, v := range r.Trace {
		if v.Agents != int64(o.Accounts) || v.Devices != r.Ready {
			r.Integrity = false
		}
	}
	if o.Mode != "http" && r.Changes["ag_ws_frames_total"] != r.Measured.Received {
		r.Integrity = false
	}
	if o.Mode != "http" {
		for _, dir := range []string{"up", "down"} {
			if v, ok := r.Changes["ag_wss_"+dir+"_seconds_count"]; ok && v != r.Measured.Received {
				r.Integrity = false
			}
		}
	}
	if o.Mode == "http" && r.Changes["ag_responses_total"] != r.Measured.Received {
		r.Integrity = false
	}
}
func valid(o options) bool {
	// The raised ceiling is restricted to the two-CPU private MySQL lab.
	if o.StreamLimit < 0 || o.StreamLimit > relay.MaxStreamLimit {
		return false
	}
	if o.StreamLimit > relay.DefaultStreamLimit && (!o.MySQL || o.Split || o.Procs != 2 || o.Profile || o.Reference) {
		return false
	}
	if o.Accounts > 4096 || o.Accounts > 0 && o.Devices > 8192/o.Accounts {
		if o.StreamLimit <= relay.DefaultStreamLimit || o.Accounts > 6144 || o.Devices < 1 || o.Devices > o.StreamLimit/2/o.Accounts {
			return false
		}
	}
	if o.Cycles != 0 && (!o.MySQL || o.Mixed || o.Fault != "" || o.Profile || o.Reference || o.Mode != "ws" || o.Accounts < 2 || o.Accounts > 2500 || o.DialRate < 250 || o.Accounts*o.Devices%2 != 0 || o.Active < 1 || o.Active > o.Accounts*o.Devices/2 || o.Cycles < 2 || o.Cycles > 12 || o.Seconds < 20 || o.Seconds > 300) {
		return false
	}
	if (o.Merge || o.Slow) && !o.Mixed {
		return false
	}
	if o.Mixed && (!o.MySQL || o.Reference || o.Profile || o.Fault != "" || o.Mode != "ws" || o.Active < 10 || o.Seconds < 12 || o.Active > 700) {
		return false
	}
	if o.Fault != "" {
		if !o.MySQL || o.Accounts < 10 || o.Mode != "ws" || o.Warm != 0 || o.Seconds < 20 || o.Reference || o.Profile || o.DialRate < 200 {
			return false
		}
		switch o.Fault {
		case "devices", "connector", "epoch", "expiry":
			if o.Active > (o.Accounts-o.Accounts/10)*o.Devices {
				return false
			}
		case "stall":
			if o.Active != 0 {
				return false
			}
		default:
			return false
		}
	}
	return o.TunnelSeconds >= 0 && o.TunnelSeconds <= 60 && o.Peers >= 1 && o.Peers <= 4 && o.GC >= 15 && o.GC <= 150 && ((o.Reference && o.Procs == 4 && !o.Split) || (!o.Reference && o.Procs >= 1 && o.Procs <= 2 && (!o.Split || o.Procs == 1))) && o.Gateway != "" && len(o.Label) < 80 && o.Accounts > 0 && o.Accounts <= 6144 && o.Devices > 0 && o.Devices <= 8 && o.Accounts*o.Devices <= relay.MaxStreamLimit/2 && o.Active >= 0 && o.Active <= o.Accounts*o.Devices && o.Rate > 0 && o.Rate <= 120 && o.Active*o.Rate <= 125000 && o.Seconds >= 1 && o.Seconds <= 360 && o.Warm >= 0 && o.Warm <= 60 && (o.Size == 256 || o.Size == 1024) && o.DialRate > 0 && o.DialRate <= 1200 && (o.Mode == "ws" || o.Mode == "closed" || o.Mode == "http") && o.FloorKiB >= 0
}
func main() {
	o := options{}
	flag.StringVar(&o.Gateway, "gateway", "", "absolute gateway binary or controlled launcher")
	flag.StringVar(&o.GatewayMem, "memory", "1520MiB", "Go soft target for the gateway only")
	flag.StringVar(&o.Mode, "mode", "ws", "ws (open-loop), closed (one WSS in flight) or http (one request in flight)")
	flag.StringVar(&o.Label, "label", "sample", "non-sensitive run label")
	flag.BoolVar(&o.MySQL, "mysql", false, "use the temporary test socket")
	flag.BoolVar(&o.Profile, "profile", false, "collect separate private diagnostic sample")
	flag.IntVar(&o.Procs, "procs", 2, "Go schedulers assigned to the gateway")
	flag.IntVar(&o.Accounts, "accounts", 8, "synthetic single-computer accounts")
	flag.IntVar(&o.Devices, "devices", 2, "independent devices per account, two WSS per device")
	flag.IntVar(&o.Active, "active", 8, "active native streams (0 for idle)")
	flag.IntVar(&o.Rate, "rate", 50, "per-stream sends per second")
	flag.IntVar(&o.Seconds, "seconds", 5, "measurement time")
	flag.IntVar(&o.Warm, "warm", 2, "warmup seconds")
	flag.IntVar(&o.Size, "size", 1024, "logical bytes")
	flag.IntVar(&o.DialRate, "dial", 230, "planned admissions per second")
	flag.Int64Var(&o.FloorKiB, "reserve", 122880, "minimum host MemAvailable")
	flag.IntVar(&o.Peers, "peers", 1, "one to four simulated Client IPs in the lab-only loopback namespace")
	flag.IntVar(&o.TunnelSeconds, "tunnel-basis", 0, "collect up to 60s of pre-WSS samples for idle footprint")
	flag.IntVar(&o.GC, "gc", 100, "gateway GOGC")
	flag.BoolVar(&o.Reference, "reference", false, "calibration only, requires an independently verified four-CPU test cgroup")
	flag.BoolVar(&o.Split, "split", false, "shared two-CPU environment only: pin one gateway scheduler to CPU 1, load client must be on CPU 0")
	flag.StringVar(&o.Fault, "fault", "", "isolated recovery exercise only (devices, connector, epoch, expiry or stall)")
	flag.BoolVar(&o.Mixed, "mixed", false, "lab delta and controls exercise")
	flag.BoolVar(&o.Merge, "merge", false, "negotiate original Hermes batch wire protocol in mixed exercise")
	flag.BoolVar(&o.Slow, "slow", false, "designate the last 1% of active clients to pause reading, observe closure and replay")
	flag.IntVar(&o.StreamLimit, "stream-limit", 0, "local startup WSS capacity, zero preserves the release default")
	flag.IntVar(&o.Cycles, "cycles", 0, "rotate each half of the device cohort in 2 to 12 windows, up to 300 seconds each")
	flag.Parse()
	if !valid(o) {
		fmt.Fprintln(os.Stderr, "invalid private experiment")
		os.Exit(2)
	}
	r := result{Clock: "CLOCK_MONOTONIC_RAW", Started: time.Now().UTC().Format(time.RFC3339), Platform: runtime.GOOS + "/" + runtime.GOARCH, Go: runtime.Version(), Config: o}
	r.Config.Gateway = filepath.Base(o.Gateway)
	func() {
		defer func() {
			if x := recover(); x != nil {
				// Do not serialize potentially sensitive driver or filesystem errors.
				r.Error = "aborted"
				reason := fmt.Sprint(x)
				for _, needle := range []string{"timeout", "isolation failed", "gateway start", "unsafe database", "private AG_TEST", "requires a private", "permission denied", "unprivileged", "invalid memory", "directory unavailable", "connection refused", "connection reset", "out of memory", "unexpected EOF", "context canceled"} {
					if strings.Contains(reason, needle) {
						r.Error = needle
						break
					}
				}
				if e, ok := x.(runtime.Error); ok {
					fmt.Fprintln(os.Stderr, "runtime error", e)
				}
			}
		}()
		execute(o, &r)
	}()
	if err := json.NewEncoder(os.Stdout).Encode(&r); err != nil || !r.Integrity {
		os.Exit(1)
	}
}
