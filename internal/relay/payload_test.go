package relay

import (
	"bytes"
	"errors"
	"fmt"
	"github.com/coder/websocket"
	"io"
	"testing"
	"testing/iotest"
)

func TestSocketReaders(t *testing.T) {
	for _, n := range []int{0, 1, 255, 256, 1024, 2047, 2048, 2049, 16384, maxSocketInput, maxSocketInput + 1} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			t.Parallel()
			msg := bytes.Repeat([]byte{0xad}, n)
			for _, r := range []io.Reader{bytes.NewReader(msg), iotest.DataErrReader(bytes.NewReader(msg)), iotest.HalfReader(bytes.NewReader(msg))} {
				got, e := readPayload(r)
				if n > maxSocketInput {
					if !errors.Is(e, websocket.ErrMessageTooBig) || got != nil {
						t.Fatal("oversized message was accepted")
					}
					continue
				}
				if e != nil || !bytes.Equal(got, msg) {
					t.Fatalf("mismatch length %v: %v", len(got), e)
				}
				_, _ = readPayload(bytes.NewBufferString("other-user"))
				if !bytes.Equal(got, msg) {
					t.Fatal("aliased reusable input storage")
				}
			}
		})
	}
	for _, n := range []int{10, 2048, 2600} {
		src := io.MultiReader(bytes.NewReader(make([]byte, n)), iotest.ErrReader(io.ErrUnexpectedEOF))
		if p, e := readPayload(src); p != nil || e == nil {
			t.Fatal("partial payload accepted")
		}
	}
}
func BenchmarkSocketRead(b *testing.B) {
	for _, n := range []int{256, 1024, 16384} {
		for _, tc := range []struct {
			name string
			f    func(io.Reader) ([]byte, error)
		}{{"readall", io.ReadAll}, {"bounded", readPayload}} {
			b.Run(fmt.Sprintf("%d/%s", n, tc.name), func(b *testing.B) {
				input := make([]byte, n)
				b.ReportAllocs()
				for b.Loop() {
					out, e := tc.f(bytes.NewReader(input))
					if e != nil || len(out) != n {
						b.Fatal(e)
					}
				}
			})
		}
	}
}
