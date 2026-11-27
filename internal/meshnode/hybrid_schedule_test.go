package meshnode

import (
	"testing"
	"time"
)

func TestHybridCadenceAlignedAndIndependentDeadlines(t *testing.T) {
	start := time.Unix(1700000000, 17)
	clock := newHybridCadence(start, 80*time.Millisecond, 120*time.Millisecond)
	checkDeadline(t, clock.next(), start, 80*time.Millisecond)
	for _, step := range []struct {
		now, motion, events, next time.Duration
	}{
		{80*time.Millisecond - time.Nanosecond, 0, 0, 80 * time.Millisecond},
		{80 * time.Millisecond, 80 * time.Millisecond, 0, 120 * time.Millisecond},
		{120 * time.Millisecond, 0, 120 * time.Millisecond, 160 * time.Millisecond},
		{160 * time.Millisecond, 160 * time.Millisecond, 0, 240 * time.Millisecond},
		{240*time.Millisecond - time.Nanosecond, 0, 0, 240 * time.Millisecond},
		{240 * time.Millisecond, 240 * time.Millisecond, 240 * time.Millisecond, 320 * time.Millisecond},
	} {
		got := clock.take(start.Add(step.now))
		checkDeadline(t, got.motion, start, step.motion)
		checkDeadline(t, got.events, start, step.events)
		checkDeadline(t, clock.next(), start, step.next)
	}
}

func TestHybridCadenceOverrunSkipsMissedSlots(t *testing.T) {
	start := time.Unix(1700000000, 17)
	clock := newHybridCadence(start, 7*time.Second, 11*time.Second)
	for _, step := range []struct {
		now, motion, events, next time.Duration
	}{
		{50 * time.Second, 7 * time.Second, 11 * time.Second, 55 * time.Second},
		{50 * time.Second, 0, 0, 55 * time.Second},
		{55*time.Second - time.Nanosecond, 0, 0, 55 * time.Second},
		{55 * time.Second, 0, 55 * time.Second, 56 * time.Second},
		{56 * time.Second, 56 * time.Second, 0, 63 * time.Second},
		{66 * time.Second, 63 * time.Second, 66 * time.Second, 70 * time.Second},
	} {
		got := clock.take(start.Add(step.now))
		checkDeadline(t, got.motion, start, step.motion)
		checkDeadline(t, got.events, start, step.events)
		checkDeadline(t, clock.next(), start, step.next)
	}
}

func checkDeadline(t *testing.T, got, start time.Time, offset time.Duration) {
	t.Helper()
	var want time.Time
	if offset != 0 {
		want = start.Add(offset)
	}
	if !got.Equal(want) {
		t.Fatalf("deadline = %s, want %s", got, want)
	}
}
