package world_test

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
)

func planSpace(t *testing.T, mode simulation.Mode, limit int) *world.Space {
	t.Helper()
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -32, Y: -32}, Max: foundation.Vec2{X: 32, Y: 32}}
	left, right := bounds, bounds
	left.Max.X, right.Min.X = 0, 0
	w, err := world.New(world.Config{ID: "world", Spaces: []world.SpaceConfig{{
		ID: "space", Bounds: bounds, ChunkSize: 4, IndexSize: 4, GhostMargin: 2,
		Mode: mode, TickInterval: 100 * time.Millisecond, EventLimit: limit,
		Cells: []partition.Cell{{ID: "left", Bounds: left}, {ID: "right", Bounds: right}},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, ok := w.Space("space")
	if !ok {
		t.Fatal("missing fixture space")
	}
	return space
}

func patchAt(target foundation.EntityID, x float64, stage string) entity.Command {
	return entity.Command{
		Target: target, Kind: entity.MoveAndSetComponent, Vector: foundation.Vec2{X: x},
		Key: "stage", Component: entity.Component{Public: true, Data: []byte(stage)},
	}
}

func requirePlan(t *testing.T, space *world.Space, start time.Time, plan simulation.Plan) {
	t.Helper()
	if err := space.ApplyPlan(context.Background(), start, plan); err != nil {
		t.Fatal(err)
	}
}

func assertEntityState(t *testing.T, space *world.Space, target foundation.EntityID, x float64, stage string) {
	t.Helper()
	snapshot, ok := space.Snapshot(target)
	if !ok || snapshot.Position.X != x || string(snapshot.Components["stage"].Data) != stage {
		t.Fatalf("entity %d state = (%+v,%t), expected x=%g stage=%q", target, snapshot, ok, x, stage)
	}
}

func TestPlanAtomicCapacityFailureAndGroupIsolation(t *testing.T) {
	ctx := context.Background()
	start := time.Unix(1_000, 0)
	space := planSpace(t, simulation.EventDriven, 2)
	first := spawn(t, space, entity.Spec{Kind: "army", Position: foundation.Vec2{X: -1}})
	second := spawn(t, space, entity.Spec{Kind: "army", Position: foundation.Vec2{X: 5}})
	firstPlan := simulation.Plan{ID: "first", Group: "march", Command: patchAt(first, -1, "first-start"), Timers: []simulation.TimedCommand{
		{At: start.Add(time.Second), Command: patchAt(first, 1, "first-due")},
	}}
	anotherPlan := simulation.Plan{ID: "second", Group: "march", Command: patchAt(second, 5, "second-start"), Timers: []simulation.TimedCommand{
		{At: start.Add(2 * time.Second), Command: patchAt(second, 7, "second-due")},
	}}
	requirePlan(t, space, start, firstPlan)
	requirePlan(t, space, start, anotherPlan)
	ghost, ok := space.Ghost("right", first)
	if !ok || string(ghost.View.Components["stage"]) != "first-start" {
		t.Fatalf("same-position atomic patch did not update Ghost: %+v, %t", ghost, ok)
	}

	replacement := simulation.Plan{ID: "replacement", Group: "march", Command: patchAt(first, 0, "cannot-commit"), Timers: []simulation.TimedCommand{
		{At: start.Add(3 * time.Second), Command: patchAt(first, 2, "later")},
		{At: start.Add(4 * time.Second), Command: patchAt(first, 3, "also-later")},
	}}
	if err := space.ApplyPlan(ctx, start, replacement); !errors.Is(err, simulation.ErrQueueFull) {
		t.Fatalf("over-capacity plan returned %v", err)
	}
	assertEntityState(t, space, first, -1, "first-start")

	for i := range 2 {
		result, err := space.Step(ctx)
		if err != nil || len(result.Events) != 1 || result.Events[0].Err != nil ||
			result.Time != foundation.SimTime(time.Duration(i+1)*time.Second) {
			t.Fatalf("step %d = %+v, %v", i, result, err)
		}
	}
	assertEntityState(t, space, first, 1, "first-due")
	assertEntityState(t, space, second, 7, "second-due")
	if authority, ok := space.Owner(first); !ok || authority.Cell != "right" || authority.Epoch != 2 {
		t.Fatalf("timer crossing did not update authority: %+v, %t", authority, ok)
	}
}

func TestPlanReplacementSurvivesCellAndTopologyMigration(t *testing.T) {
	ctx := context.Background()
	start := time.Unix(1_000, 0)
	space := planSpace(t, simulation.EventDriven, 2)
	target := spawn(t, space, entity.Spec{Kind: "army", Position: foundation.Vec2{X: -2}})
	requirePlan(t, space, start, simulation.Plan{ID: "old", Group: "march", Command: patchAt(target, -2, "old"), Timers: []simulation.TimedCommand{
		{At: start.Add(time.Second), Command: patchAt(target, 2, "orphan")},
	}})
	replacement := simulation.Plan{ID: "replacement", Group: "march", Command: patchAt(target, 0, "new"), Timers: []simulation.TimedCommand{
		{At: start.Add(2 * time.Second), Command: patchAt(target, 3, "crossed")},
		{At: start.Add(3 * time.Second), Command: patchAt(target, 5, "arrived")},
	}}
	invalid := replacement
	invalid.Timers = append([]simulation.TimedCommand(nil), replacement.Timers...)
	invalid.Timers[1].Command.Vector.X = 32
	if err := space.ApplyPlan(ctx, start, invalid); !errors.Is(err, world.ErrOutOfWorld) {
		t.Fatalf("invalid future coordinate returned %v", err)
	}
	assertEntityState(t, space, target, -2, "old")
	expected := replacement.Command
	expected.ExpectedVersion = 99
	invalid = replacement
	invalid.Command = expected
	if err := space.ApplyPlan(ctx, start, invalid); !errors.Is(err, entity.ErrVersionConflict) {
		t.Fatalf("stale initial patch returned %v", err)
	}
	assertEntityState(t, space, target, -2, "old")

	requirePlan(t, space, start, replacement)
	assertEntityState(t, space, target, 0, "new")
	topology := space.Topology()
	_, err := space.ApplyTopology(ctx, world.TopologyPlan{ID: "merge", ExpectedVersion: topology.Version,
		Cells: []partition.Cell{{ID: "joined", Bounds: topology.Bounds}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		result, err := space.Step(ctx)
		if err != nil || len(result.Events) != 1 || result.Events[0].Err != nil ||
			result.Time != foundation.SimTime(time.Duration(i+2)*time.Second) {
			t.Fatalf("step %d = %+v, %v", i, result, err)
		}
	}
	assertEntityState(t, space, target, 5, "arrived")
	if authority, ok := space.Owner(target); !ok || authority.Cell != "joined" {
		t.Fatalf("authority after moving and merging = %+v, %t", authority, ok)
	}
}

func TestPlanDespawnReleasesTimerCapacity(t *testing.T) {
	ctx := context.Background()
	start := time.Unix(1_000, 0)
	space := planSpace(t, simulation.EventDriven, 1)
	target := spawn(t, space, entity.Spec{Kind: "army"})
	plan := simulation.Plan{ID: "first-plan", Group: "march", Command: patchAt(target, 1, "start"), Timers: []simulation.TimedCommand{
		{At: start.Add(time.Second), Command: patchAt(target, 3, "pending")},
	}}
	requirePlan(t, space, start, plan)
	if err := space.Apply(ctx, entity.Command{Target: target, Kind: entity.Despawn}); err != nil {
		t.Fatal(err)
	}
	other := spawn(t, space, entity.Spec{Kind: "army"})
	plan.Command.Target, plan.Timers[0].Command.Target = other, other
	requirePlan(t, space, start, plan)
	result, err := space.Step(ctx)
	if err != nil || len(result.Events) != 1 || result.Events[0].Target != other || result.Events[0].Err != nil {
		t.Fatalf("step after target despawn = %+v, %v", result, err)
	}
}

func TestSimulationEventAndHybridBoundaries(t *testing.T) {
	ctx := context.Background()
	for _, test := range []struct {
		mode      simulation.Mode
		firstTime time.Duration
		firstX    float64
	}{
		{mode: simulation.EventDriven, firstTime: 25 * time.Millisecond, firstX: 0},
		{mode: simulation.Hybrid, firstTime: 25 * time.Millisecond, firstX: 0.25},
		{mode: simulation.FixedTick, firstTime: 100 * time.Millisecond, firstX: 1},
	} {
		t.Run(string(test.mode), func(t *testing.T) {
			space := planSpace(t, test.mode, 2)
			target := spawn(t, space, entity.Spec{Kind: "army", Velocity: foundation.Vec2{X: 10}})
			if test.mode == simulation.EventDriven {
				empty, err := space.Step(ctx)
				if err != nil || empty.Time != 0 || empty.Tick != 0 {
					t.Fatalf("idle event-driven step = %+v, %v", empty, err)
				}
			}
			patch := entity.Command{Kind: entity.SetComponent, Target: target, Key: "marker"}
			if _, err := space.Schedule(ctx, foundation.SimTime(25*time.Millisecond), patch); err != nil {
				t.Fatal(err)
			}
			first, err := space.Step(ctx)
			if err != nil || first.Time != foundation.SimTime(test.firstTime) || len(first.Events) != 1 || first.Events[0].Err != nil {
				t.Fatalf("first boundary = %+v, %v", first, err)
			}
			snapshot, ok := space.Snapshot(target)
			if !ok || math.Abs(snapshot.Position.X-test.firstX) > 1e-9 {
				t.Fatalf("first movement = %+v, %t", snapshot, ok)
			}
			if test.mode == simulation.Hybrid {
				next, err := space.Step(ctx)
				snapshot, _ := space.Snapshot(target)
				if err != nil || next.Time != foundation.SimTime(100*time.Millisecond) || math.Abs(snapshot.Position.X-1) > 1e-9 {
					t.Fatalf("hybrid period shifted after event: next=%+v err=%v position=%v", next, err, snapshot.Position)
				}
			}
		})
	}
}

func TestEventRunnerDoesNotAdvanceToFutureDeadline(t *testing.T) {
	space := planSpace(t, simulation.EventDriven, 2)
	target := spawn(t, space, entity.Spec{Kind: "army"})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	patch := entity.Command{Kind: entity.SetComponent, Target: target, Key: "marker"}
	if _, err := space.Schedule(ctx, foundation.SimTime(time.Hour), patch); err != nil {
		t.Fatal(err)
	}
	if _, err := space.Schedule(ctx, foundation.SimTime(time.Millisecond), patch); err != nil {
		t.Fatal(err)
	}
	stop := errors.New("first scheduled event was observed")
	var observed world.TickResult
	err := space.Run(ctx, func(result world.TickResult) error {
		observed = result
		return stop
	})
	if !errors.Is(err, stop) || observed.Time != foundation.SimTime(time.Millisecond) || len(observed.Events) != 1 {
		t.Fatalf("runner did not limit logical advance to wall time: %+v, %v", observed, err)
	}
}

func TestElapsedPlanRunsInDeadlineOrderWithoutRewinding(t *testing.T) {
	ctx := context.Background()
	start := time.Unix(1000, 0)
	space := planSpace(t, simulation.EventDriven, 4)
	target := spawn(t, space, entity.Spec{Kind: "army", Position: foundation.Vec2{X: -2}})
	if _, err := space.Schedule(ctx, foundation.SimTime(3*time.Second), patchAt(target, -2, "previous")); err != nil {
		t.Fatal(err)
	}
	before, err := space.Step(ctx)
	if err != nil || before.Time != foundation.SimTime(3*time.Second) {
		t.Fatalf("advance fixture: %+v %v", before, err)
	}
	requirePlan(t, space, start, simulation.Plan{ID: "late", Group: "march", Command: patchAt(target, -2, "pending"),
		Timers: []simulation.TimedCommand{
			{At: start.Add(time.Second), Command: patchAt(target, 1, "first")},
			{At: start.Add(2 * time.Second), Command: patchAt(target, 3, "arrived")},
		},
	})
	assertEntityState(t, space, target, -2, "pending")
	if _, err := space.Schedule(ctx, foundation.SimTime(time.Second), patchAt(target, -2, "invalid")); !errors.Is(err, simulation.ErrDeadline) {
		t.Fatalf("standalone scheduling accepted an elapsed deadline: %v", err)
	}
	now, err := space.Step(ctx)
	if err != nil || now.Time != before.Time || len(now.Events) != 2 {
		t.Fatalf("elapsed events rewound the clock or were skipped: %+v %v", now, err)
	}
	for i, event := range now.Events {
		if event.Err != nil || event.At != foundation.SimTime(time.Duration(i+1)*time.Second) {
			t.Fatalf("deadline order not retained: %+v", now.Events)
		}
	}
	assertEntityState(t, space, target, 3, "arrived")
}
