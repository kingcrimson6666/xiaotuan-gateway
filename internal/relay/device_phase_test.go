package relay

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestDevicePhaseNeverDelaysFirstCheck(t *testing.T) {
	const step = 4 * time.Second
	const slot = 20 * time.Millisecond
	for _, at := range []time.Duration{-17*step - 1, -slot, 0, 1, slot - 1, step - 1, step, 11*step + 3} {
		for i := range int(step / slot) {
			wait := deviceDelay(at, step, uint64(i))
			if wait <= 0 || wait > step {
				t.Fatalf("wait %s exceeds %s", wait, step)
			}
			phase := ((at+wait)%step + step) % step
			if phase != time.Duration(i)*slot {
				t.Fatalf("at %s slot %d got %s", at, i, phase)
			}
		}
	}
	for _, step := range []time.Duration{1, 7 * time.Millisecond, time.Second + 1} {
		for range 100 {
			if d := deviceDelay(-step*3, step, ^uint64(0)); d <= 0 || d > step {
				t.Fatalf("first check %s for step %s", d, step)
			}
		}
	}
}

func TestSameDeviceChannelsShareScheduleOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const step = 4 * time.Second
		checks := [2][]time.Time{}
		first := time.Now()
		key := devicePhase("alice", "phone")
		wait := deviceDelay(first.Sub(phaseOrigin), step, key)
		for i := range 2 {
			if i == 1 {
				time.Sleep(3 * time.Millisecond)
			}
			p := phasedCheck(step, devicePhase("alice", "phone"), func() bool {
				checks[i] = append(checks[i], time.Now())
				// A failed check must stop this channel independently.
				return i == 1 && len(checks[i]) < 3
			})
			defer p.close()
		}
		time.Sleep(4 * step)
		synctest.Wait()
		if len(checks[0]) != 1 || len(checks[1]) != 3 {
			t.Fatalf("%v", checks)
		}
		if !checks[0][0].Equal(first.Add(wait)) {
			t.Fatal("unexpected first check")
		}
		for i, stamp := range checks[1] {
			if i > 0 && stamp.Sub(checks[1][i-1]) != step {
				t.Fatal("missed scheduled check")
			}
			if stamp.Sub(checks[0][0])%step != 0 {
				t.Fatal("split phase", checks)
			}
		}
	})
}
