package main

import (
	"context"
	"time"

	"golang.org/x/sys/unix"
)

// A timekeeping correction inside some VMs speeds up CLOCK_MONOTONIC
// relative to the host. Keep deadlines for authentication and cancellation
// on Go's regular clocks. Pace the driver and count elapsed time on Linux
// CLOCK_MONOTONIC_RAW, validated against the host's independent stopwatch.
// This value must never be used as a wall timestamp or a JWT deadline.
type reading int64

func rawNow() reading {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC_RAW, &ts); err != nil {
		panic("raw clock unavailable")
	}
	return reading(ts.Nano())
}

func (t reading) Add(d time.Duration) reading { return t + reading(d) }
func elapsedRaw(t reading) time.Duration      { return time.Duration(rawNow() - t) }

// Wakeups are hints. A timer using Go's clock may fire early with respect
// to the raw clock. Retry until the target or cancellation, without spinning.
func rawWait(ctx context.Context, timer *time.Timer, until reading) bool {
	for ctx.Err() == nil {
		left := time.Duration(until - rawNow())
		if left <= 0 {
			return true
		}
		timer.Reset(min(left, time.Second))
		select {
		case <-timer.C:
		case <-ctx.Done():
			return false
		}
	}
	return false
}

func rawSleep(ctx context.Context, until reading) bool {
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	return rawWait(ctx, timer, until)
}

// A bounded escape timer, independent of the measured interval and of the
// five-second drain gate. Keep slack if the guest clock is slewing.
func driveTimeout(seconds int) time.Duration {
	span := time.Duration(seconds) * time.Second
	return span + span/10 + 7*time.Second
}
