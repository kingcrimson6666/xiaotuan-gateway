package pipe

import (
	"sync/atomic"
	"time"
)

// Stamp stays in process, never on the wire. Wall clock changes cannot
// affect measurements. A zero marker denotes an untimed control frame.
type Stamp int64

var epoch = time.Now()

func Mark() Stamp { return Stamp(time.Since(epoch)) + 1 }

var bounds = [...]int64{25, 50, 100, 200, 300, 400, 500, 750, 1000, 1250, 1500, 1750, 2000, 2500, 3000, 4000, 5000, 6000, 7000, 8000, 9000, 9500, 10000, 12000, 15000, 20000, 25000, 30000, 40000, 50000, 75000, 100000, 200000, 500000, 1000000}

type Latency struct {
	bins  [len(bounds) + 1]atomic.Uint64
	total atomic.Uint64
}

func (h *Latency) Observe(start, end Stamp) {
	if start == 0 || end < start {
		return
	}
	ns := int64(end - start)
	h.total.Add(uint64(ns))
	us := (ns + 999) / 1000
	for i, v := range bounds {
		if us <= v {
			h.bins[i].Add(1)
			return
		}
	}
	h.bins[len(bounds)].Add(1)
}

// Snapshot reports exclusive bin counts. Exporters build the cumulative form.
func (h *Latency) Snapshot() ([len(bounds)]int64, [len(bounds) + 1]uint64, uint64) {
	var out [len(bounds) + 1]uint64
	for i := range out {
		out[i] = h.bins[i].Load()
	}
	return bounds, out, h.total.Load()
}
