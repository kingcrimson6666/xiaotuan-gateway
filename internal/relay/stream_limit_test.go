package relay

import (
	"personal-agent/platform/internal/access"
	"testing"
)

func TestConfiguredStreamLimit(t *testing.T) {
	for _, tc := range []struct{ in, want int }{{-1, -1}, {0, 16384}, {1, 1}, {20000, 20000}, {24576, 24576}, {24577, -1}, {1 << 29, -1}} {
		s, err := NewWithStreamLimit(nil, access.Verifier{}, tc.in)
		if tc.want == -1 {
			if err == nil || s != nil {
				t.Fatal("unbounded capacity accepted", tc.in)
			}
			continue
		}
		if err != nil || cap(s.Streams) != tc.want || cap(s.Slots) != 4096 {
			t.Fatal("invalid capacity or HTTP budget", tc.in)
		}
	}
}
