package workload

import (
	"context"
	"slices"
	"testing"
	"time"
)

func TestRoundIntervalPlansIndependentlyOfTick(t *testing.T) {
	for _, tc := range []struct {
		duration, interval time.Duration
		wantRounds         int
	}{
		{duration: time.Minute, wantRounds: 1200},
		{duration: time.Minute, interval: 5 * time.Second, wantRounds: 12},
		{duration: time.Minute + time.Nanosecond, interval: 5 * time.Second, wantRounds: 13},
		{duration: time.Second, interval: 5 * time.Second, wantRounds: 1},
	} {
		c := baseConfig()
		c.Duration, c.RoundInterval, c.Samples = tc.duration, tc.interval, 0
		prepared, err := c.prepare()
		if err != nil || prepared.tick != 50*time.Millisecond || prepared.rounds != tc.wantRounds {
			t.Fatalf("duration=%v interval=%v: rounds=%d tick=%v err=%v", c.Duration, c.RoundInterval, prepared.rounds, prepared.tick, err)
		}
	}
}

func TestPacedRoundsCountInterruptedAndUnstartedSlots(t *testing.T) {
	c := baseConfig()
	c.Duration, c.RoundInterval, c.Samples = 100*time.Millisecond, 20*time.Millisecond, 0
	prepared, err := c.prepare()
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	report := Report{Paced: true, RoundSchedule: new(RoundSchedule)}
	var seen []int
	lag, elapsed := runRounds(context.Background(), prepared, start, func(ctx context.Context, round int) {
		deadline, ok := ctx.Deadline()
		if !ok || !deadline.Equal(start.Add(c.Duration)) {
			t.Fatal("fixed schedule did not reach the operation as a deadline")
		}
		seen = append(seen, round)
		<-ctx.Done()
	}, &report)
	want := RoundSchedule{Started: 1, Missed: 4, Interrupted: 1, OverranSlot: 1}
	if len(report.RoundOverruns) != 1 || report.RoundOverruns[0].RoundIndex != 0 {
		t.Fatalf("overrun evidence did not identify the interrupted slot: %+v", report.RoundOverruns)
	}
	trace := report.RoundOverruns[0]
	if trace.StartLagNS+trace.CostNS-int64(c.RoundInterval) != trace.OverrunNS {
		t.Fatalf("recorded slot delay disagrees with its input timings: %+v", trace)
	}
	if elapsed != c.Duration || *report.RoundSchedule != want || report.RoundsCompleted != 0 ||
		!slices.Equal(seen, []int{0}) || len(lag) != 1 {
		t.Fatalf("incomplete count: elapsed=%v rounds=%v schedule=%+v lag=%v", elapsed, seen, report.RoundSchedule, lag)
	}
}

func TestPacedSampleRoundsRemainSerialAfterAnOverrun(t *testing.T) {
	c := baseConfig()
	c.Samples, c.RoundInterval = 2, 5*time.Millisecond
	prepared, err := c.prepare()
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now().Add(-time.Second)
	report := Report{Paced: true, RoundSchedule: new(RoundSchedule)}
	var seen []int
	lag, _ := runRounds(context.Background(), prepared, start, func(_ context.Context, round int) {
		seen = append(seen, round)
	}, &report)
	if want := (RoundSchedule{Started: 2, OverranSlot: 2}); *report.RoundSchedule != want ||
		report.RoundsCompleted != 2 || !slices.Equal(seen, []int{0, 1}) || len(lag) != 2 || lag[1] < int64(time.Second-c.RoundInterval) {
		t.Fatalf("overrun count: rounds=%v schedule=%+v lag=%v", seen, report.RoundSchedule, lag)
	}
}
