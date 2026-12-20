package relay

import (
	"fmt"
	"testing"
	"time"

	"personal-agent/platform/internal/access"
)

// Keep the active set constant. Measures local issue+consume bookkeeping
// with live tickets, without network or TLS.
func BenchmarkIssueWithLiveTickets(b *testing.B) {
	for _, n := range []int{32, 1024, 4000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			s := New(nil, access.Verifier{})
			owner := access.Person{Account: "bench", Device: "desk", Expires: time.Now().Add(time.Hour)}
			for i := 0; i < n; i++ {
				if _, ok := s.issue(owner, "interactive"); !ok {
					b.Fatal("setup")
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				key, ok := s.issue(owner, "interactive")
				if !ok {
					b.Fatal("issue")
				}
				s.mu.Lock()
				delete(s.tickets, key)
				s.mu.Unlock()
			}
		})
	}
}
