package relay

import (
	"bytes"
	"github.com/coder/websocket"
	"io"
	"sync"
)

const maxSocketInput = 256 << 10

// Read into a short-lived buffer only AFTER receiving a data frame header.
// Partial, untrusted reads must not retain a pooled slice after handoff, and
// the queued payload must never alias a later caller's scratch space.
var smallReads = sync.Pool{New: func() any { return new([2048]byte) }}

func readPayload(src io.Reader) ([]byte, error) {
	scratch := smallReads.Get().(*[2048]byte)
	used := 0
	defer func() { clear(scratch[:used]); smallReads.Put(scratch) }()
	for used < len(scratch) {
		n, err := src.Read(scratch[used:])
		used += n
		if err == io.EOF {
			return bytes.Clone(scratch[:used]), nil
		}
		if err != nil {
			return nil, err
		}
		if n == 0 {
			return nil, io.ErrNoProgress
		}
	}
	// The connection's own read limit remains in force, including fragments.
	out, err := io.ReadAll(io.MultiReader(bytes.NewReader(scratch[:used]), io.LimitReader(src, int64(maxSocketInput-used+1))))
	if err != nil {
		return nil, err
	}
	if len(out) > maxSocketInput {
		return nil, websocket.ErrMessageTooBig
	}
	return out, nil
}
