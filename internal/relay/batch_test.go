package relay

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

func delta(s, turn string, seq, segment, offset int, text string) []byte {
	return []byte(fmt.Sprintf(`{"jsonrpc":"2.0","method":"event","params":{"type":"message.delta","session_id":%q,"seq":%d,"payload":{"turn_id":%q,"segment":%d,"offset":%d,"text":%q}}}`, s, seq, turn, segment, offset, text))
}

func TestPreserveEveryBoundaryAndUTF16Offset(t *testing.T) {
	for _, boundary := range []string{"tool.start", "approval.request", "message.complete", "message.interrupted", "message.interim", "prompt.cancelled"} {
		t.Run(boundary, func(t *testing.T) {
			var got [][]byte
			var counts []int
			b := batchWriter{send: func(data []byte, count int) error {
				counts = append(counts, count)
				if count == 1 {
					got = append(got, data)
					return nil
				}
				if len(data) > batchLimit || count > batchFrames {
					t.Fatal("size violation")
				}
				for range count {
					n := int(binary.BigEndian.Uint32(data))
					got = append(got, data[4:4+n])
					data = data[4+n:]
				}
				if len(data) != 0 {
					t.Fatal("trailing bytes")
				}
				return nil
			}}
			marker := []byte(fmt.Sprintf(`{"jsonrpc":"2.0","method":"event","params":{"type":%q}}`, boundary))
			input := [][]byte{
				delta("a", "one", 1, 0, 0, "云🎧"), delta("a", "one", 2, 0, 3, "甲"), delta("a", "one", 3, 0, 4, "乙"),
				marker, delta("a", "one", 4, 0, 5, "先"), delta("a", "one", 5, 0, 6, "后"), delta("a", "one", 6, 0, 7, "。"),
				delta("b", "one", 7, 0, 8, "a"), delta("b", "two", 8, 0, 9, "b"), delta("b", "two", 9, 1, 10, "c"),
				delta("b", "two", 11, 1, 11, "d"), delta("b", "two", 12, 1, 99, "e"),
				[]byte(`{"jsonrpc":"2.0","id":1,"result":{"text":"message.delta"}}`),
			}
			now := time.Now()
			for i, data := range input {
				if err := b.push(now, data); err != nil {
					t.Fatal(err)
				}
				if i == 0 && len(got) != 1 {
					t.Fatal("first fragment delayed")
				}
				if i == 2 && len(got) != 1 {
					t.Fatal("lost batching")
				}
				if i == 3 && len(got) != 4 {
					t.Fatal("crossed a boundary")
				}
			}
			if err := b.flush(); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(input, got) || !reflect.DeepEqual(counts, []int{1, 2, 1, 1, 2, 1, 1, 1, 1, 1, 1}) {
				t.Fatalf("bad output: %v", counts)
			}
		})
	}
}
func TestBatchDeadlineAndByteCeiling(t *testing.T) {
	var count, writes int
	b := batchWriter{send: func(data []byte, n int) error {
		if n > batchFrames || len(data) > batchLimit || n == 0 {
			t.Fatal("unbounded batch")
		}
		count += n
		writes++
		return nil
	}}
	now := time.Now()
	for i := range 101 {
		if err := b.push(now, delta("a", "x", i+1, 1, 10000*i, strings.Repeat("x", 10000))); err != nil {
			t.Fatal(err)
		}
	}
	if writes != 34 || count != 100 {
		t.Fatal(writes, count)
	}
	if err := b.push(now.Add(batchWindow), delta("a", "x", 102, 1, 1010000, "!")); err != nil {
		t.Fatal(err)
	}
	if count != 102 {
		t.Fatal("expired frames were not flushed")
	}
	if err := b.flush(); err != nil || count != 102 {
		t.Fatal(err, count)
	}
}
func TestUnknownOrIncompleteDeltasStayRaw(t *testing.T) {
	good := delta("x", "x", 9, 0, 0, "汉字")
	for _, bad := range [][]byte{nil, good[:15], bytes.ReplaceAll(good, []byte(`"offset":0,`), nil),
		bytes.ReplaceAll(good, []byte(`"seq":9`), []byte(`"seq":0`)),
		bytes.ReplaceAll(good, []byte(`"method":`), []byte(`"id":1,"method":`)),
		bytes.ReplaceAll(good, []byte("汉字"), []byte(strings.Repeat("a", batchLimit)))} {
		if _, _, ok := parseDelta(bad); ok {
			t.Error("unsafe delta admitted")
		}
	}
}
