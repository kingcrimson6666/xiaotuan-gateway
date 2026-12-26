package relay

import (
	"database/sql"
	"fmt"
	"net/http"
	"personal-agent/platform/internal/pipe"
	"runtime/metrics"
	"time"
)

var limitsUS = [...]int64{100, 250, 500, 1000, 2500, 5000, 10000, 50000, 500000}

func (m *Metrics) observe(d time.Duration) {
	m.UpstreamNS.Add(uint64(d.Nanoseconds()))
	for i, v := range limitsUS {
		if d.Microseconds() <= v {
			m.Latency[i].Add(1)
			return
		}
	}
	m.Latency[len(limitsUS)].Add(1)
}

// Metrics is mounted only on the separate local diagnostics listener.
func (s *Service) Metrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	m := &s.Stats
	fmt.Fprintf(w, "ag_https_paced_total %d\nag_https_delay_ns_total %d\nag_https_limit_per_second %d\n",
		m.IngressPaced.Load(), m.IngressDelayNS.Load(), m.IngressPerSec.Load())
	tripped, probing := s.Registry.CircuitCounts()
	fmt.Fprintf(w, "ag_circuits_open %d\nag_circuit_probes_inflight %d\n", tripped, probing)
	draining := 0
	if s.draining.Load() {
		draining = 1
	}
	fmt.Fprintf(w, "ag_draining %d\nag_http_capacity %d\nag_control_capacity %d\nag_control_inflight %d\nag_wss_reserved %d\nag_limiter_keys %d\n",
		draining, cap(s.Slots), cap(s.controls), len(s.controls), len(s.Streams), s.limits.active.Load()+s.controlLimits.active.Load())
	fmt.Fprintf(w, "ag_circuit_opens_total %d\nag_circuit_probes_total %d\nag_circuit_recovered_total %d\nag_circuit_rejected_total %d\n",
		m.CircuitOpens.Load(), m.CircuitProbes.Load(), m.CircuitRecovered.Load(), m.CircuitRejected.Load())
	fmt.Fprintf(w, "ag_stream_write_timeouts_total %d\n", m.WriteTimeouts.Load())
	fmt.Fprintf(w, "ag_owner_recheck_failures_total %d\n", m.OwnerFailed.Load())
	if d, ok := s.Directory.(interface {
		OwnerStats() (uint64, uint64, uint64)
	}); ok {
		groups, checks, failed := d.OwnerStats()
		fmt.Fprintf(w, "ag_owner_groups_total %d\nag_owner_periodic_total %d\nag_owner_group_failures_total %d\n", groups, checks, failed)
	}
	fmt.Fprintf(w, "ag_stream_recheck_failures_total %d\nag_stream_ping_failures_total %d\n", m.RecheckFailed.Load(), m.PingFailed.Load())
	if d, ok := s.Directory.(interface {
		RecheckStats() (uint64, uint64, uint64)
	}); ok {
		groups, checks, failed := d.RecheckStats()
		fmt.Fprintf(w, "ag_sql_groups_total %d\nag_sql_periodic_total %d\nag_sql_group_failures_total %d\n", groups, checks, failed)
	}
	if d, ok := s.Directory.(interface{ Stats() sql.DBStats }); ok {
		st := d.Stats()
		fmt.Fprintf(w, "ag_sql_waits_total %d\nag_sql_wait_ns_total %d\nag_sql_open %d\nag_sql_busy %d\n", st.WaitCount, st.WaitDuration.Nanoseconds(), st.OpenConnections, st.InUse)
	}
	latency(w, "ag_wss_up_seconds", &m.Up)
	latency(w, "ag_wss_down_seconds", &m.Down)

	fmt.Fprintf(w, "ag_client_cancelled_total %d\nag_timeouts_total %d\nag_agent_disconnects_total %d\nag_authorization_changed_total %d\n", m.Cancelled.Load(), m.TimedOut.Load(), m.Disconnected.Load(), m.PermissionChanged.Load())
	samples := []metrics.Sample{{Name: "/gc/cycles/total:gc-cycles"}, {Name: "/memory/classes/heap/objects:bytes"}, {Name: "/sched/goroutines:goroutines"}, {Name: "/memory/classes/heap/stacks:bytes"}, {Name: "/gc/heap/allocs:bytes"}, {Name: "/gc/heap/live:bytes"}, {Name: "/cpu/classes/gc/total:cpu-seconds"}}
	metrics.Read(samples)
	fmt.Fprintf(w, "ag_gc_cycles_total %d\nag_heap_bytes %d\nag_goroutines %d\n", samples[0].Value.Uint64(), samples[1].Value.Uint64(), samples[2].Value.Uint64())
	fmt.Fprintf(w, "ag_stack_bytes %d\nag_alloc_bytes_total %d\nag_gc_live_bytes %d\nag_gc_cpu_us_total %d\n", samples[3].Value.Uint64(), samples[4].Value.Uint64(), samples[5].Value.Uint64(), uint64(samples[6].Value.Float64()*1e6))
	bounds, counts, ns := s.Budget.Durations()
	var observed uint64
	fmt.Fprintln(w, "# TYPE ag_queue_seconds histogram")
	for i, us := range bounds {
		observed += counts[i]
		fmt.Fprintf(w, "ag_queue_seconds_bucket{le=\"%g\"} %d\n", float64(us)/1e6, observed)
	}
	observed += counts[len(bounds)]
	fmt.Fprintf(w, "ag_queue_seconds_bucket{le=\"+Inf\"} %d\nag_queue_seconds_count %d\nag_queue_seconds_sum %g\n", observed, observed, float64(ns)/1e9)
	if s.Cluster != nil {
		s.Cluster.Metrics(w)
	}
	used, peak, rejected := s.Budget.Snapshot()
	fmt.Fprintf(w, "ag_queue_bytes %d\nag_queue_peak_bytes %d\nag_queue_rejections_total %d\n", used, peak, rejected)
	fmt.Fprintf(w, "ag_ws_frames_total %d\nag_ws_writes_total %d\nag_commands_inflight %d\n", m.Frames.Load(), m.Writes.Load(), len(s.Slots))
	fmt.Fprintf(w, "ag_wss_capacity %d\n", cap(s.Streams))
	fmt.Fprintf(w, "ag_agents %d\nag_devices %d\nag_registrations_total %d\nag_commands_total %d\nag_responses_total %d\nag_drops_total %d\nag_rejections_total %d\nag_payload_bytes_total %d\n", s.Registry.Count(), m.Devices.Load(), m.Registrations.Load(), m.Commands.Load(), m.Responses.Load(), m.Drops.Load(), m.Rejected.Load(), m.Bytes.Load())
	fmt.Fprintln(w, "# TYPE ag_upstream_seconds histogram")
	fmt.Fprintf(w, "ag_upstream_seconds_sum %g\n", float64(m.UpstreamNS.Load())/1e9)
	var total uint64
	for i, v := range limitsUS {
		total += m.Latency[i].Load()
		fmt.Fprintf(w, "ag_upstream_seconds_bucket{le=\"%g\"} %d\n", float64(v)/1e6, total)
	}
	total += m.Latency[len(limitsUS)].Load()
	fmt.Fprintf(w, "ag_upstream_seconds_bucket{le=\"+Inf\"} %d\nag_upstream_seconds_count %d\n", total, total)
}

func latency(w http.ResponseWriter, name string, h *pipe.Latency) {
	bounds, n, sum := h.Snapshot()
	fmt.Fprintf(w, "# TYPE %s histogram\n", name)
	var cumulative uint64
	for i, us := range bounds {
		cumulative += n[i]
		fmt.Fprintf(w, "%s_bucket{le=\"%g\"} %d\n", name, float64(us)/1e6, cumulative)
	}
	cumulative += n[len(bounds)]
	fmt.Fprintf(w, "%s_bucket{le=\"+Inf\"} %d\n%s_count %d\n%s_sum %g\n", name, cumulative, name, cumulative, name, float64(sum)/1e9)
}
