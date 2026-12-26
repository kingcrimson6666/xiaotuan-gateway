package pipe

import (
	"testing"
	"time"
)

func TestOwnerDelay(t *testing.T) {
	const slot = 50 * time.Millisecond
	step := 4 * time.Second
	for _, now := range []time.Duration{-slot - 1, -1, 0, 1, slot - 1, slot, slot + 1, 17*time.Second + 3*time.Millisecond} {
		seen := map[time.Duration]bool{}
		for n := time.Duration(0); n < step; n += slot {
			first := ownerDelay(now, step, n)
			if first <= 0 || first > step || (now+first)%slot != 0 || seen[first] {
				t.Fatalf("now %s slot %s delay %s", now, slot, first)
			}
			seen[first] = true
			if first != ownerDelay(now, step, n+slot-1) {
				t.Fatal("slot changed")
			}
		}
	}
	for _, step := range []time.Duration{time.Nanosecond, 10 * time.Millisecond, 799 * time.Millisecond} {
		if ownerDelay(time.Hour, step, step-1) != 1 {
			t.Fatal("unaligned or short period must keep its original random offset")
		}
	}
}
