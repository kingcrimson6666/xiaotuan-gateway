// Counter collection is separate from the gateway's authenticated API.
package main

import (
	"context"
	"fmt"
	"io"
	"math/bits"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Fixed-size logarithmic buckets: exact through 256 us, <0.8% thereafter.
// The upper edge is reported, never the midpoint.
type histogram struct {
	bins [4096]atomic.Uint64
	high atomic.Int64
}

func recordMax(p *atomic.Int64, v int64) {
	for prev := p.Load(); v > prev; prev = p.Load() {
		if p.CompareAndSwap(prev, v) {
			return
		}
	}
}
func (h *histogram) add(v int64) {
	v = max(v, 0)
	off := max(0, bits.Len64(uint64(v))-8)
	k := int(v>>off) + 128*off
	h.bins[min(len(h.bins)-1, k)].Add(1)
	recordMax(&h.high, v)
}

type quantiles struct {
	N                        uint64
	P50, P95, P99, P999, Max int64
}

type bin struct {
	Upper int64
	Count uint64
}

func (h *histogram) points() []bin {
	var result []bin
	for i := range h.bins {
		count := h.bins[i].Load()
		if count > 0 {
			shift := max(i/128-1, 0)
			edge := int64(((i - 128*shift + 1) << shift) - 1)
			result = append(result, bin{min(edge, h.high.Load()), count})
		}
	}
	return result
}

func (h *histogram) summary() quantiles {
	var out quantiles
	for i := range h.bins {
		out.N += h.bins[i].Load()
	}
	out.Max = h.high.Load()
	if out.N == 0 {
		return out
	}
	p := []*int64{&out.P50, &out.P95, &out.P99, &out.P999}
	per := []uint64{500, 950, 990, 999}
	var n uint64
	j := 0
	for i := range h.bins {
		n += h.bins[i].Load()
		shift := max(i/128-1, 0)
		edge := int64(((i - 128*shift + 1) << shift) - 1)
		for j < 4 && n*1000 >= out.N*per[j] {
			*p[j] = min(edge, out.Max)
			j++
		}
		if j == 4 {
			break
		}
	}
	return out
}

type snapshot struct {
	Anon, File, Kernel, Shmem, Socket, Reclaim, DriverTicks                                                                                     int64
	Cpus, CPUQuota                                                                                                                              string
	Max, Current, Peak, Swap, High, OOM, Usec, Throttled, GroupCPUStall, MemStall, RssKiB, VmPeakKiB, FD, ProcTicks, DriverRssKiB, AvailableKiB int64
}

func file(p string) string  { b, _ := os.ReadFile(p); return strings.TrimSpace(string(b)) }
func number(s string) int64 { v, _ := strconv.ParseInt(s, 10, 64); return v }
func kv(s string) map[string]int64 {
	out := make(map[string]int64)
	for _, l := range strings.Split(s, "\n") {
		f := strings.Fields(l)
		if len(f) >= 2 {
			out[strings.TrimSuffix(f[0], ":")] = number(f[1])
		}
	}
	return out
}
func pressure(path string) int64 {
	for _, word := range strings.Fields(file(path)) {
		if v, ok := strings.CutPrefix(word, "total="); ok {
			return number(v)
		}
	}
	return -1
}
func readResources(pid int) snapshot {
	p := fmt.Sprintf("/proc/%d/", pid)
	ss := file(p + "status")
	stats := kv(ss)
	cpus := ""
	for _, row := range strings.Split(ss, "\n") {
		if strings.HasPrefix(row, "Cpus_allowed_list:") {
			cpus = strings.TrimSpace(strings.SplitN(row, ":", 2)[1])
		}
	}
	stat := strings.Fields(file(p + "stat"))
	var ticks int64
	if len(stat) >= 15 {
		ticks = number(stat[13]) + number(stat[14])
	}
	root := filepath.Join("/sys/fs/cgroup", strings.TrimPrefix(file(p+"cgroup"), "0::/")) + "/"
	statsMem := kv(file(root + "memory.stat"))
	cpu := kv(file(root + "cpu.stat"))
	mem := kv(file(root + "memory.events"))
	// Modern procfs exposes the number of open files in the directory
	// metadata. Listing thousands of entries once per second perturbs the
	// workload, especially on the driver. Retain a fallback for older kernels.
	var fd int64
	if info, err := os.Stat(p + "fd"); err == nil {
		fd = info.Size()
	}
	if fd <= 0 {
		entries, _ := os.ReadDir(p + "fd")
		fd = int64(len(entries))
	}
	var driver int64
	if v := strings.Fields(file("/proc/self/stat")); len(v) > 14 {
		driver = number(v[13]) + number(v[14])
	}
	return snapshot{Anon: statsMem["anon"], File: statsMem["file"], Kernel: statsMem["kernel"], Shmem: statsMem["shmem"], Socket: statsMem["sock"], Reclaim: statsMem["inactive_file"], DriverTicks: driver, Cpus: cpus, CPUQuota: file(root + "cpu.max"), Max: number(file(root + "memory.max")), Current: number(file(root + "memory.current")), Peak: number(file(root + "memory.peak")), Swap: number(file(root + "memory.swap.current")), High: mem["high"], OOM: mem["oom_kill"], Usec: cpu["usage_usec"], Throttled: cpu["throttled_usec"], GroupCPUStall: pressure(root + "cpu.pressure"), MemStall: pressure(root + "memory.pressure"), RssKiB: stats["VmRSS"], VmPeakKiB: stats["VmHWM"], FD: fd, ProcTicks: ticks, DriverRssKiB: kv(file("/proc/self/status"))["VmRSS"], AvailableKiB: kv(file("/proc/meminfo"))["MemAvailable"]}
}

type metrics map[string]int64

func (s *sandbox) scrape() metrics {
	ctx, cancel := context.WithTimeout(s.ctx, 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", s.admin+"/metrics", nil)
	resp, e := s.stats.Do(req)
	if e != nil {
		return nil
	}
	defer resp.Body.Close()
	b, e := io.ReadAll(io.LimitReader(resp.Body, 65536))
	if e != nil {
		return nil
	}
	m := make(metrics)
	for _, line := range strings.Split(string(b), "\n") {
		f := strings.Fields(line)
		if len(f) == 2 && strings.HasPrefix(f[0], "ag_") {
			if strings.HasSuffix(f[0], "_sum") {
				continue
			}
			m[f[0]] = number(f[1])
		}
	}
	return m
}
func diff(before, after metrics) metrics {
	out := make(metrics)
	for k, v := range after {
		if strings.Contains(k, "_bucket") || strings.HasSuffix(k, "_total") || strings.HasSuffix(k, "_count") || strings.HasSuffix(k, "_sum") {
			out[k] = v - before[k]
		}
	}
	return out
}

type sample struct {
	Second                                                                                                                                                         int
	MemoryMiB, AvailableMiB, RSSKiB, DriverKiB, FD, GoRoutines, HeapKiB, Agents, Devices, Queue, SQLWaits, CPUms, HostPressureMs, ThrottleMs, Sent, Received, Late int64
}

func (s *sandbox) monitor(parent context.Context, o options, r *result, l *load) func() {
	ctx, stop := context.WithCancel(parent)
	var wg sync.WaitGroup
	wg.Go(func() {
		t := time.NewTimer(time.Hour)
		start := rawNow()
		defer t.Stop()
		before := readResources(s.pid)
		n := 0
		var high int
		for rawWait(ctx, t, start.Add(time.Duration(n+1)*time.Second)) {
			n++
			cur := readResources(s.pid)
			m := s.scrape()
			if m == nil {
				r.MissedSamples++
				continue
			}
			r.Trace = append(r.Trace, sample{n, cur.Current >> 20, cur.AvailableKiB >> 10, cur.RssKiB, cur.DriverRssKiB, cur.FD, m["ag_goroutines"], m["ag_heap_bytes"] >> 10, m["ag_agents"], m["ag_devices"], m["ag_queue_bytes"], m["ag_sql_waits_total"], (cur.Usec - before.Usec) / 1000, (cur.GroupCPUStall - before.GroupCPUStall) / 1000, (cur.Throttled - before.Throttled) / 1000, l.sent.Load(), l.got.Load(), l.late.Load()})
			before = cur
			if cur.Max > 0 && cur.Current*10 >= cur.Max*9 {
				high++
			} else {
				high = 0
			}
			if high >= 10 || cur.FD > 55705 || cur.OOM > r.Start.OOM || cur.AvailableKiB < o.FloorKiB {
				r.ResourceStop = true
				s.cancel()
				return
			}
		}
	})
	return func() { stop(); wg.Wait() }
}
func median(v []int64) int64 {
	if len(v) == 0 {
		return 0
	}
	a := slices.Clone(v)
	slices.Sort(a)
	return a[len(a)/2]
}
