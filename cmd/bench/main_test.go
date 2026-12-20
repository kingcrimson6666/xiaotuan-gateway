package main

import (
	"encoding/json"
	"testing"
)

func TestSizesAndPercentiles(t *testing.T) {
	for _, n := range []int{256, 1024, 4096} {
		for _, i := range []int{0, 1, 49, 50, 999999} {
			x := frame(77, i, n)
			if len(x) != n || !json.Valid(x) {
				t.Fatal("length or encoding")
			}
		}
	}
	if q := distribution([]int64{3, 2, 6, 1, 5, 4}); q.P50 != 3 || q.P95 != 6 || q.P99 != 6 {
		t.Fatal(q)
	}
}
func TestNeverTargetExternalHost(t *testing.T) {
	if _, err := run(options{url: "https://outside.invalid", workers: 1, n: 1, rate: 1, size: 256}); err == nil {
		t.Fatal("unsafe target")
	}
}
