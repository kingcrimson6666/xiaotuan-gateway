package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestIdentityAndSequence(t *testing.T) {
	for _, id := range []int{0, 1, 2, 511, 8191} {
		p := packet(id, 256)
		if !bytes.HasPrefix(p, header(id)) || !belongs(p, id) || belongs(p, id+1) {
			t.Fatal("device binding")
		}
		for _, n := range []int{0, 49, 100000077, 0xffff0001} {
			stamp(p, n)
			if fromHex(p[indexPos:indexPos+8]) != n {
				t.Fatal("sequence")
			}
		}
	}
	var n atomic.Int64
	g := guarded{id: 6, q: make(chan []byte, 1), bad: &n}
	if g.Write(context.Background(), packet(7, 256)) == nil || n.Load() != 1 {
		t.Fatal("wrong stream")
	}
}
func TestTimingAndDenominator(t *testing.T) {
	var h histogram
	for i := 1; i <= 10000; i++ {
		h.add(int64(i))
	}
	q := h.summary()
	if q.P99 < 9900 || q.P99 > 9979 || q.Max != 10000 || q.P50 < 5000 || q.P50 > 5040 {
		t.Fatalf("bad quantiles %+v", q)
	}
	l := newLoad(options{Seconds: 5, Active: 2, Rate: 100}, false)
	if l.due(1, 0) != int64(5*time.Millisecond) {
		t.Fatal("not phased")
	}
	l.sent.Add(1000)
	l.got.Add(999)
	l.latest.Add(6e9)
	r := l.result()
	if r.clean() || r.Goodput != 166.5 || r.Missing != 1 {
		t.Fatalf("missing or late omitted %+v", r)
	}
	l.got.Add(1)
	if !l.result().clean() {
		t.Fatal("complete trial")
	}
	for _, v := range []*atomic.Int64{&l.duplicate, &l.corrupt, &l.order, &l.unknown, &l.fail, &l.reject} {
		v.Store(1)
		if l.result().clean() {
			t.Fatal("invalid sample counted")
		}
		v.Store(0)
	}
}
func TestBounds(t *testing.T) {
	o := options{GC: 100, Peers: 1, Procs: 2, Gateway: "gateway", Mode: "ws", Seconds: 60, Size: 1024, Rate: 100, Accounts: 30, Devices: 2, Active: 20, DialRate: 200}
	if !valid(o) {
		t.Fatal("valid")
	}
	o.Active = 61
	if valid(o) {
		t.Fatal("invalid devices")
	}
	o.Active = 1
	o.Rate = 121
	if valid(o) {
		t.Fatal("invalid rate")
	}
}

func TestSecondCapacityTier(t *testing.T) {
	o := options{GC: 100, Peers: 4, Procs: 2, Gateway: "gateway", MySQL: true, Mode: "ws", Seconds: 300, Size: 1024, Rate: 50, Accounts: 5000, Devices: 2, DialRate: 900}
	if valid(o) {
		t.Fatal("large run requires explicit capacity")
	}
	o.StreamLimit = 20000
	if !valid(o) {
		t.Fatal("private lab must support 20000 WSS")
	}
	o.Accounts++
	if valid(o) {
		t.Fatal("over capacity high tier")
	}
	o.Accounts = 6144
	o.StreamLimit = 24576
	if !valid(o) {
		t.Fatal("exact limit")
	}
	o.StreamLimit++
	if valid(o) {
		t.Fatal("above limit")
	}
	o.StreamLimit = 24576
	o.MySQL = false
	if valid(o) {
		t.Fatal("unexpected fixed fixture")
	}
	o.MySQL = true
	o.Procs = 1
	if valid(o) {
		t.Fatal("unexpected shared setting")
	}
}

func TestAdmissionFailureAccounting(t *testing.T) {
	var a admission
	a.failed(&http.Response{StatusCode: 429}, context.Canceled)
	a.failed(nil, syscall.EADDRINUSE)
	a.failed(nil, syscall.EADDRNOTAVAIL)
	a.failed(nil, context.DeadlineExceeded)
	for _, key := range []string{"status_429", "address_in_use", "no_local_address", "timeout"} {
		if a.reasons[key] != 1 {
			t.Fatal(a.reasons)
		}
	}
	var h histogram
	for i := 0; i < 20000; i++ {
		h.add(int64(i))
	}
	var n uint64
	var upper int64 = -1
	for _, b := range h.points() {
		if b.Upper <= upper {
			t.Fatal("non-increasing histogram")
		}
		n += b.Count
		upper = b.Upper
	}
	if n != h.summary().N || upper != h.summary().Max {
		t.Fatal("truncated histogram")
	}
}

func TestMixedFrameAndReplayBoundaries(t *testing.T) {
	for _, size := range []int{256, 1024} {
		p := wirePacket(333, size, true)
		for _, n := range []int{0, 1, 123456, 100000001, 200010000} {
			markData(p, n, true)
			if !json.Valid(p) || fromHex(p[indexPos:indexPos+8]) != n || !belongs(p, 333) {
				t.Fatal("message delta", n)
			}
			var payload struct {
				Params struct {
					Seq     int
					Payload struct{ Offset int }
				}
			}
			if json.Unmarshal(p, &payload) != nil || payload.Params.Payload.Offset != 100000000+n || payload.Params.Seq != payload.Params.Payload.Offset {
				t.Fatal("wrong offset")
			}
		}
		one := append(binary.BigEndian.AppendUint32(nil, uint32(len(p))), p...)
		two := append(bytes.Clone(one), one...)
		if !batchValid(two) || batchValid(one) || batchValid(nil) || batchValid(append(two, 0)) || batchValid(bytes.Repeat(one, 33)) || batchValid([]byte{0, 0, 0, 0}) {
			t.Fatal("boundaries")
		}
		reader := receivedFrames{raw: two}
		for range 2 {
			_, data, e := reader.next()
			if e != nil || !bytes.Equal(p, data) {
				t.Fatal("batch bytes")
			}
		}
		if reader.raw != nil {
			t.Fatal("batch retained")
		}
	}
}
func TestSeparateExercises(t *testing.T) {
	o := options{GC: 100, Peers: 1, Procs: 2, Gateway: "child", Mode: "ws", Rate: 50, Seconds: 30, DialRate: 600, Accounts: 50, Devices: 2, Active: 25, Size: 1024, MySQL: true, Mixed: true, Slow: true}
	if !valid(o) {
		t.Fatal("mixed")
	}
	o.Fault = "epoch"
	if valid(o) {
		t.Fatal("ambiguous")
	}
	o.Mixed = false
	o.Slow = false
	if !valid(o) {
		t.Fatal("recovery")
	}
	o.MySQL = false
	if valid(o) {
		t.Fatal("fault without private DB")
	}
}

func TestSustainedRotationBounds(t *testing.T) {
	o := options{GC: 100, Peers: 1, Procs: 2, Gateway: "child", Mode: "ws", Rate: 50, Seconds: 300, DialRate: 600, Accounts: 50, Devices: 2, Active: 50, Size: 1024, MySQL: true, Cycles: 12}
	if !valid(o) {
		t.Fatal("hour case")
	}
	o.Cycles = 13
	if valid(o) {
		t.Fatal("overlong")
	}
	o.Cycles = 3
	o.Active = 51
	if valid(o) {
		t.Fatal("rotated an active client")
	}
	o.Active = 40
	o.Seconds = 360
	if valid(o) {
		t.Fatal("refresh gap")
	}
}

func TestRawScheduleHonorsDeadlineAndCancellation(t *testing.T) {
	begin := rawNow()
	deadline := begin.Add(2 * time.Millisecond)
	if !rawSleep(t.Context(), deadline) || rawNow() < deadline {
		t.Fatal("early timer")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if rawSleep(ctx, rawNow().Add(time.Hour)) {
		t.Fatal("wait ignored cancellation")
	}
	if driveTimeout(300) < 330*time.Second {
		t.Fatal("monotonic safety margin")
	}
}
