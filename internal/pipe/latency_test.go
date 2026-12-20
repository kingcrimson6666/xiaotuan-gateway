package pipe

import "testing"

func TestForwardHistogramEdges(t *testing.T) {
	var h Latency
	h.Observe(0, 100)
	h.Observe(9, 1)
	h.Observe(1, 25001)
	h.Observe(1, 25002)
	h.Observe(1, 1000000002)
	_, bins, sum := h.Snapshot()
	if bins[0] != 1 || bins[1] != 1 || bins[len(bins)-1] != 1 || sum != 1000050002 {
		t.Fatalf("unexpected buckets %v %v", bins, sum)
	}
}
