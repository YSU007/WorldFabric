package distributed_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeDurableWorkersKeepFixedMotionWithSeparatedTickPhases(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	const (
		interval = time.Second
		west     = 100 * time.Millisecond
		east     = 600 * time.Millisecond
	)
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.SimulationMode = simulation.FixedTick
		config.TickInterval = interval
		config.DurableHandoffBatch = true
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
	})
	collector := startTracedWorkerPair(t, c, batchReadyPath, nil,
		[]string{"-tick-phase-offset", west.String()}, []string{"-tick-phase-offset", east.String()})
	_, action := hybridCadenceProfiles(t, c)
	store := geometryAuthorityStore(c)
	start, velocity := foundation.Vec2{X: -.5}, foundation.Vec2{X: 1}
	player, err := action.Join(c.ctx, profile.JoinRequest{Name: "phase crossing", Position: start})
	if err != nil {
		t.Fatal(err)
	}
	before := failoverRecord(t, c.ctx, store, player)
	requireAuthority(t, before.Authority, player, "west", 1)
	if before.Fencing == "" || before.State.Position != start {
		t.Fatalf("fixture did not persist active west player: %+v", before)
	}
	if err := action.Input(c.ctx, player, profile.InputRequest{ID: "start-phased-crossing", Velocity: velocity}); err != nil {
		t.Fatal(err)
	}
	moved := awaitHybridHandoff(t, c, store, before, foundation.Vec2{X: .5})
	if moved.Migration.Destination.ViewVersion != before.State.ViewVersion+1 ||
		moved.Migration.Destination.Velocity != velocity || c.eastProxy.batchReadyCalls.Load() != 1 {
		t.Fatalf("west did not take exactly one full motion step before the fenced handoff: %+v", moved)
	}
	requireGeometryStaleWriter(t, c, c.west, before, "stale-phased-west-authority")

	var trace string
	var starts map[string][]int64
	waitFor(t, c.ctx, "both Workers export at least four phased Tick roots and the Ready chain", func(context.Context) error {
		var err error
		trace, err = collector.handoffTrace("world.tick", "world.handoff.batch")
		if err != nil {
			return err
		}
		starts, err = collector.motionTickStarts()
		if err != nil {
			return err
		}
		if len(starts["west"]) < 4 || len(starts["east"]) < 4 {
			return fmt.Errorf("insufficient Tick roots: west=%d east=%d", len(starts["west"]), len(starts["east"]))
		}
		return nil
	})
	westStarts, eastStarts := starts["west"][:4], starts["east"][:4]
	requirePhasedTickStarts(t, "west", westStarts, interval, west)
	requirePhasedTickStarts(t, "east", eastStarts, interval, east)
	separations := matchingTickSeparations(t, westStarts, eastStarts, interval, east-west)

	if err := action.Input(c.ctx, player, profile.InputRequest{ID: "stop-phased-crossing"}); err != nil {
		t.Fatal(err)
	}
	parked := failoverRecord(t, c.ctx, store, player)
	destination := moved.Migration.Destination
	if parked.Authority != moved.Authority || parked.Fencing != moved.Fencing || parked.State.Velocity != (foundation.Vec2{}) ||
		parked.State.ViewVersion <= destination.ViewVersion || parked.State.Position.Y != destination.Position.Y {
		t.Fatalf("east did not preserve authority while taking subsequent fixed steps: %+v", parked)
	}
	steps := parked.State.ViewVersion - destination.ViewVersion
	if distance := parked.State.Position.X - destination.Position.X; distance != float64(steps)*velocity.X*interval.Seconds() {
		t.Fatalf("east motion did not advance one fixed step per public version: steps=%d distance=%g", steps, distance)
	}
	expected := map[foundation.EntityID]float64{player: parked.State.Position.X}
	c.awaitTopologyViews(c.west, expected)
	c.awaitTopologyViews(c.east, expected)
	t.Logf("verified four Tick starts per Worker at phases %v and %v, same-slot separations %v, fenced crossing trace %s and %d fixed east steps",
		west, east, separations, trace, steps)
}

func (c *workerTraceCollector) motionTickStarts() (map[string][]int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return nil, c.err
	}
	starts := make(map[string][]int64, 2)
	for _, span := range c.spans {
		if span.Name != "world.tick" || span.Parent != "" || span.Kind != 1 {
			continue
		}
		if span.StartTime <= 0 {
			return nil, fmt.Errorf("Worker %s exported a Tick without a valid start time", span.worker)
		}
		starts[span.worker] = append(starts[span.worker], span.StartTime)
	}
	for _, times := range starts {
		slices.Sort(times)
	}
	return starts, nil
}

const phaseObservationTolerance = 200 * time.Millisecond

func requirePhasedTickStarts(t *testing.T, worker string, starts []int64, interval, offset time.Duration) {
	t.Helper()
	for i, start := range starts {
		phase := time.Duration(start % int64(interval))
		if lag := phase - offset; lag < -20*time.Millisecond || lag > phaseObservationTolerance {
			t.Fatalf("%s Tick start phase %v is outside the observation window for %v", worker, phase, offset)
		}
		if i > 0 {
			gap := time.Duration(start - starts[i-1])
			if gap < interval-phaseObservationTolerance || gap > interval+phaseObservationTolerance {
				t.Fatalf("%s Tick start gap %v differs from fixed interval %v", worker, gap, interval)
			}
		}
	}
}

func matchingTickSeparations(t *testing.T, west, east []int64, interval, expected time.Duration) []time.Duration {
	t.Helper()
	byUTCSlot := make(map[int64]int64, len(west))
	for _, start := range west {
		byUTCSlot[start/int64(interval)] = start
	}
	var separations []time.Duration
	for _, start := range east {
		westStart, sameSlot := byUTCSlot[start/int64(interval)]
		if !sameSlot {
			continue
		}
		delta := time.Duration(start - westStart)
		if delta < expected-phaseObservationTolerance || delta > expected+phaseObservationTolerance {
			t.Fatalf("actual Worker separations did not match their configured phases: got %v, expected %v", delta, expected)
		}
		separations = append(separations, delta)
	}
	if len(separations) < 2 {
		t.Fatalf("fewer than two common Tick slots: west=%v east=%v", west, east)
	}
	return separations
}
