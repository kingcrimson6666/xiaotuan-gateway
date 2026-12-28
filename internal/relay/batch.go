package relay

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"sync"
	"time"
)

// BatchProtocol is opt-in. Individual frames remain text. A binary message
// contains 2..32 repetitions of [u32 big-endian byte length][original JSON].
// Never decode/re-encode JSON on the bridge (e.g. long integers and escapes).
const BatchProtocol = "pa-native-batch-v1"
const (
	batchWindow = 24 * time.Millisecond
	batchLimit  = 32 << 10
	batchFrames = 32
)

type continuation struct {
	session, turn        string
	seq, segment, offset uint64
}

var deltaMarker = []byte("message.delta")

type deltaFrame struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  struct {
		Type    string `json:"type"`
		Session string `json:"session_id"`
		Seq     uint64 `json:"seq"`
		Payload struct {
			Text    string  `json:"text"`
			Turn    string  `json:"turn_id"`
			Segment *uint64 `json:"segment"`
			Offset  *uint64 `json:"offset"`
		} `json:"payload"`
	} `json:"params"`
}

// Unmarshal may leave absent fields unchanged, even on a partial error.
// Return a completely cleared value after each frame.
var deltaFrames = sync.Pool{New: func() any { return new(deltaFrame) }}

func parseDelta(raw []byte) (start, next continuation, ok bool) {
	if len(raw)+4 > batchLimit || !bytes.Contains(raw, deltaMarker) {
		return
	}
	frame := deltaFrames.Get().(*deltaFrame)
	defer func() {
		*frame = deltaFrame{}
		deltaFrames.Put(frame)
	}()
	if json.Unmarshal(raw, frame) != nil || frame.ID != nil || frame.JSONRPC != "2.0" || frame.Method != "event" {
		return
	}
	p := frame.Params
	d := p.Payload
	if p.Type != "message.delta" || p.Session == "" || p.Seq == 0 || p.Seq > 1<<53 || d.Text == "" || d.Turn == "" || d.Segment == nil || d.Offset == nil || *d.Offset > 1<<53 {
		return
	}
	start = continuation{p.Session, d.Turn, p.Seq, *d.Segment, *d.Offset}
	next = start
	next.seq++
	// Hermes counts UTF-16 code units, including both halves of astral symbols.
	for _, r := range d.Text {
		next.offset++
		if r > 0xffff {
			next.offset++
		}
	}
	return start, next, true
}

type batchWriter struct {
	// Only a synchronous writer may borrow scratch. The default send
	// contract allows consumers to retain the original frame bytes.
	borrow   bool
	scratch  []byte
	send     func([]byte, int) error
	expected continuation
	messages [][]byte
	size     int
	until    time.Time
	last     time.Time
}

func (b *batchWriter) flush() error {
	n := len(b.messages)
	if n == 0 {
		return nil
	}
	var data []byte
	if n == 1 {
		data = b.messages[0]
	} else {
		if b.borrow && b.size <= 2048 {
			if b.scratch == nil {
				b.scratch = make([]byte, 0, 2048)
			}
			data = b.scratch[:0]
			defer clear(b.scratch[:b.size])
		} else {
			data = make([]byte, 0, b.size)
		}
		for _, p := range b.messages {
			data = binary.BigEndian.AppendUint32(data, uint32(len(p)))
			data = append(data, p...)
		}
	}
	clear(b.messages)
	b.messages = b.messages[:0]
	b.size = 0
	b.until = time.Time{}
	return b.send(data, n)
}
func (b *batchWriter) push(now time.Time, raw []byte) error {
	start, next, ok := parseDelta(raw)
	// Sparse streams cannot save a write inside a window. After a long
	// enough gap, start a fresh burst rather than delaying a lone packet.
	same := ok && b.expected == start && now.Sub(b.last) < batchWindow
	b.last = now
	b.expected = next
	if !same || (!b.until.IsZero() && !now.Before(b.until)) || b.size+4+len(raw) > batchLimit {
		if err := b.flush(); err != nil {
			return err
		}
	}
	if !same {
		return b.send(raw, 1)
	} // First fragment and every boundary are immediate.
	if len(b.messages) == 0 {
		b.until = now.Add(batchWindow)
	}
	b.messages = append(b.messages, raw)
	b.size += 4 + len(raw)
	// At ~50 tokens/s the next useful delta is already near the deadline.
	// Flush the pair instead of adding four more milliseconds of idle time.
	if len(b.messages) >= batchFrames || b.size == batchLimit ||
		(len(b.messages) >= 2 && b.until.Sub(now) <= batchWindow/2) {
		return b.flush()
	}
	return nil
}
