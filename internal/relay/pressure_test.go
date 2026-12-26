package relay

import (
	"testing"
	"time"

	"personal-agent/platform/internal/pipe"
)

func TestIngressRespondsToLatencyWithoutReusingStaleSamples(t *testing.T) {
	var m Metrics
	var p setupPressure
	batch := func(good, bad int) {
		for range good {
			m.Up.Observe(pipe.Stamp(100), pipe.Stamp(100+500*time.Microsecond))
		}
		for range bad {
			m.Up.Observe(pipe.Stamp(100), pipe.Stamp(100+2*time.Millisecond))
		}
	}
	if p.limit(384, 2, &m) != 384 {
		t.Fatal("initial rate")
	}
	batch(198, 2)
	if p.limit(384, 2, &m) != 384 {
		t.Fatal("at threshold")
	}
	batch(197, 3)
	if p.limit(384, 2, &m) != 288 {
		t.Fatal("slow upstream")
	}
	for range 6 {
		batch(10, 190)
		p.limit(384, 2, &m)
	}
	if p.budget != 192 {
		t.Fatal("should keep room for new connections")
	}
	batch(200, 0)
	if p.limit(384, 2, &m) != 240 {
		t.Fatal("additive recovery")
	}
	if p.limit(2048, 2, &m) != 2048 {
		t.Fatal("idle activity should expire")
	}
}
