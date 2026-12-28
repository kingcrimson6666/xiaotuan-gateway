package relay

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestDeltaFieldsCannotLeakAcrossFrames(t *testing.T) {
	const workers = 8
	var group sync.WaitGroup
	for lane := range workers {
		group.Go(func() {
			session := fmt.Sprintf("topic-%d", lane)
			good := delta(session, "turn", 7, 2, 6, "甲🌙")
			for _, field := range []string{
				`"turn_id":"turn",`, `"session_id":"` + session + `",`, `"seq":7,`,
				`"type":"message.delta",`, `"segment":2,`, `"offset":6,`,
				`"jsonrpc":"2.0",`, `"method":"event",`, `,"text":"甲🌙"`,
			} {
				missing := bytes.Replace(good, []byte(field), nil, 1)
				if bytes.Equal(good, missing) {
					t.Errorf("missing fixture field %s", field)
					return
				}
				// A type error can occur after other fields have been populated.
				wrong := bytes.Replace(good, []byte(`"offset":6`), []byte(`"offset":"six"`), 1)
				for range 8 {
					a, b, ok := parseDelta(good)
					if !ok || a.session != session || b.seq != 8 || b.offset != 9 {
						t.Errorf("wrong continuation %v %v", a, b)
						return
					}
					for _, p := range [][]byte{missing, wrong, missing} {
						if _, _, ok := parseDelta(p); ok {
							t.Errorf("unexpected continuation after %s", field)
							return
						}
					}
				}
			}
		})
	}
	group.Wait()
}

func TestBorrowedBatchClearsScratchOnSuccessAndFailure(t *testing.T) {
	writeError := errors.New("writer stopped")
	var previous *byte
	for _, fail := range []bool{false, true} {
		var calls int
		b := batchWriter{borrow: true}
		for round, size := range []int{32, 12, 1500} {
			p := bytes.Repeat([]byte{'a'}, size)
			q := bytes.Repeat([]byte{'b'}, size)
			b.messages = append(b.messages, p, q)
			b.size = len(p) + len(q) + 8
			b.until = time.Now().Add(batchWindow)
			b.send = func(frame []byte, n int) error {
				calls++
				if n != 2 || len(frame) != 2*size+8 || binary.BigEndian.Uint32(frame[:4]) != uint32(size) ||
					binary.BigEndian.Uint32(frame[size+4:]) != uint32(size) ||
					!bytes.Equal(frame[4:4+size], p) || !bytes.Equal(frame[8+size:], q) {
					t.Fatal("wrong batch bytes")
				}
				if round == 0 {
					previous = &frame[0]
				}
				if (&frame[0] == previous) != (round < 2) {
					t.Fatal("unexpected scratch lifetime")
				}
				if fail {
					return writeError
				}
				return nil
			}
			if err := b.flush(); (fail && err != writeError) || (!fail && err != nil) {
				t.Fatalf("delivery error not preserved: %v", err)
			}
			if cap(b.scratch) != 2048 || !bytes.Equal(b.scratch[:cap(b.scratch)], make([]byte, cap(b.scratch))) ||
				len(b.messages) != 0 || b.size != 0 || !b.until.IsZero() {
				t.Fatal("retained batch or unbounded scratch")
			}
			if err := b.flush(); err != nil || calls != round+1 {
				t.Fatal("replayed an already written batch")
			}
		}
	}
}

func TestBorrowedBatchDeadlineAndPriorityBoundary(t *testing.T) {
	now := time.Now()
	var kinds []int
	b := batchWriter{borrow: true, send: func(p []byte, n int) error {
		kinds = append(kinds, n)
		return nil
	}}
	for i := range 4 {
		if err := b.push(now.Add(time.Duration(i)*time.Millisecond), delta("a", "b", i+1, 0, i, "字")); err != nil {
			t.Fatal(err)
		}
	}
	if !b.until.Equal(now.Add(time.Millisecond + batchWindow)) {
		t.Fatal("a following event extended the original deadline")
	}
	if err := b.push(now.Add(4*time.Millisecond), []byte(`{"params":{"type":"approval.request"}}`)); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(kinds) != "[1 3 1]" || !b.until.IsZero() {
		t.Fatalf("unexpected boundary %v", kinds)
	}
}

func BenchmarkDeltaPair(b *testing.B) {
	a := delta("work", "round", 1, 0, 0, strings.Repeat("x", 60))
	c := delta("work", "round", 2, 0, 60, strings.Repeat("x", 60))
	first, _, _ := parseDelta(a)
	var sent int
	w := batchWriter{borrow: true, send: func(p []byte, n int) error {
		sent += n
		return nil
	}}
	start := time.Now()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w.expected, w.last = first, start
		if w.push(start, a) != nil || w.push(start.Add(20*time.Millisecond), c) != nil {
			b.Fatal("unexpected delivery error")
		}
	}
	if sent != 2*b.N {
		b.Fatal(sent)
	}
}
