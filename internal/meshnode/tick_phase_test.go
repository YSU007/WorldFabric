package meshnode

import (
	"context"
	"errors"
	"math/big"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestFirstTickPhaseDeadline(t *testing.T) {
	const interval = 100 * time.Millisecond
	for _, tc := range []struct {
		name             string
		now, phase, want time.Duration
	}{
		{"zero phase", 0, 0, 100 * time.Millisecond},
		{"before epoch", -1, 0, 0},
		{"before negative boundary", -80 * time.Millisecond, 25 * time.Millisecond, -75 * time.Millisecond},
		{"on negative boundary", -75 * time.Millisecond, 25 * time.Millisecond, 25 * time.Millisecond},
		{"positive wrap", 26 * time.Millisecond, 25 * time.Millisecond, 125 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now, want := time.Unix(0, int64(tc.now)), time.Unix(0, int64(tc.want))
			got := firstTickPhaseDeadline(now, interval, tc.phase)
			if !got.Equal(want) {
				t.Fatalf("deadline = %s, want %s", got, want)
			}
		})
	}
}

func TestFirstTickPhaseDeadlineExactEpochRemainder(t *testing.T) {
	for _, now := range []time.Time{
		time.Date(1000, 4, 8, 7, 12, 4, 123456789, time.UTC),
		time.Now(),
		time.Date(2500, 4, 8, 7, 12, 4, 123456789, time.UTC),
	} {
		for _, interval := range []time.Duration{1, 119 * time.Millisecond, 1<<63 - 1} {
			phase := interval / 7
			// Direct arbitrary-precision epoch nanos provide an independent
			// reference without the int64 UnixNano range restriction.
			elapsed := new(big.Int).Mul(big.NewInt(now.Unix()), big.NewInt(int64(time.Second)))
			elapsed.Add(elapsed, big.NewInt(int64(now.Nanosecond())))
			elapsed.Sub(elapsed, big.NewInt(int64(phase)))
			remainder := time.Duration(elapsed.Mod(elapsed, big.NewInt(int64(interval))).Int64())
			want := now.Add(interval - remainder)
			if got := firstTickPhaseDeadline(now, interval, phase); got != want {
				t.Fatalf("deadline from %s every %s at phase %s = %s, want %s", now, interval, phase, got, want)
			}
		}
	}
}

func TestTickPhaseLongPauseSkipsOverdueSlots(t *testing.T) {
	const interval, phase = 100 * time.Millisecond, 25 * time.Millisecond
	start := time.Unix(0, 0)
	deadline := firstTickPhaseDeadline(start, interval, phase)
	resumed := start.Add(23*time.Hour + 10*time.Millisecond)
	if got := takeDeadline(&deadline, resumed, interval); !got.Equal(start.Add(phase)) {
		t.Fatalf("first pending deadline = %s, want %s", got, start.Add(phase))
	}
	want := start.Add(23*time.Hour + phase)
	if got := takeDeadline(&deadline, resumed, interval); !got.IsZero() || !deadline.Equal(want) {
		t.Fatalf("unexpected second dispatch after the pause: got %s, next %s, want next %s", got, deadline, want)
	}
}

func TestRunAtTickPhaseValidatesDurableCadence(t *testing.T) {
	const interval = 50 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		name          string
		phase, events time.Duration
		durable       bool
		want          error
	}{
		{"explicit zero", 0, 0, true, context.Canceled},
		{"last valid phase", interval - 1, 0, true, context.Canceled},
		{"negative", -1, 0, true, world.ErrConfig},
		{"interval endpoint", interval, 0, true, world.ErrConfig},
		{"independent events", 0, interval, true, world.ErrConfig},
		{"ephemeral", 0, 0, false, ErrPersistentMode},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := &Node{config: mesh.Config{TickInterval: interval, HybridEventInterval: tc.events}}
			if tc.durable {
				n = newTickFixture(t, authoritykv.NewMemory())
				n.config.TickInterval, n.config.HybridEventInterval = interval, tc.events
			}
			if err := n.RunAtTickPhase(ctx, tc.phase); !errors.Is(err, tc.want) {
				t.Fatalf("RunAtTickPhase returned %v, want %v", err, tc.want)
			}
		})
	}
}

func TestRunAtTickPhasePreservesCombinedStep(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	n := newTickFixture(t, authoritykv.NewMemory())
	n.config.SimulationMode, n.config.TickInterval = simulation.Hybrid, 125*time.Millisecond
	start := tickMover(t, n)
	velocity := foundation.Vec2{X: 8}
	pending, err := n.store.Commit(ctx, n.identity(), start, authority.Update{State: start.State, Timers: []authority.Timer{{
		ID: "phased-velocity", At: time.Now().Add(-time.Second), Command: entity.Command{
			Target: start.Authority.Entity, Kind: entity.SetVelocity, Vector: velocity,
		},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- n.RunAtTickPhase(ctx, 37*time.Millisecond) }()
	poll := time.NewTicker(time.Millisecond)
	defer poll.Stop()
	for {
		motion, events, coalesced := n.load.cadenceSnapshot()
		if motion.attempts > motion.failures {
			if events.attempts != 0 || coalesced != 0 {
				t.Fatal("legacy combined cadence reported an independent event poll")
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case err := <-done:
			t.Fatalf("worker stopped before its first pass: %v", err)
		case <-poll.C:
		}
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("phased worker did not exit on cancellation: %v", err)
	}
	moved := readTickMover(t, n, start.Authority.Entity)
	if len(moved.Timers) != 0 || moved.State.Velocity != velocity || moved.State.Version < pending.State.Version+2 ||
		moved.State.Position.X-start.State.Position.X != float64(moved.State.Version-pending.State.Version-1) {
		t.Fatalf("phased Tick did not apply the due timer followed by fixed velocity steps: %+v", moved)
	}
}
