package profile_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
)

func TestLocalPlanReceiptDoesNotReplaceNewerGroup(t *testing.T) {
	ctx := context.Background()
	runtime, _, start := runtimeFixture(t, 1, profile.WithReceiptLimit(2))
	var adapter profile.PlanRuntime = runtime
	target := spawn(t, adapter, entity.Spec{Kind: "army"})
	initial := position(t, adapter, target)
	first := simulation.Plan{ID: "route-1", Group: "route", Command: entity.Command{
		Kind: entity.SetComponent, Target: target, Key: "route",
		Component:           entity.Component{Public: true, Data: []byte("first")},
		ExpectedViewVersion: initial.Version,
	}, Timers: []simulation.TimedCommand{{
		At: start.Add(150 * time.Millisecond), Command: entity.Command{Kind: entity.Move, Target: target, Vector: foundation.Vec2{X: 4}},
	}}}

	bad := first
	bad.Timers = append([]simulation.TimedCommand(nil), first.Timers...)
	bad.Timers[0].Command.Vector.X = 40
	requireError(t, adapter.SubmitPlan(ctx, bad), world.ErrOutOfWorld)
	if view := position(t, adapter, target); view.Version != initial.Version || len(view.Components) != 0 {
		t.Fatalf("invalid plan partially applied: %+v", view)
	}

	var callers sync.WaitGroup
	for range 16 {
		callers.Add(1)
		go func() {
			defer callers.Done()
			if err := adapter.SubmitPlan(ctx, first); err != nil {
				t.Error(err)
			}
		}()
	}
	callers.Wait()
	after := position(t, adapter, target)
	if after.Version != initial.Version+1 || string(after.Components["route"]) != "first" {
		t.Fatalf("duplicate plan changed initial state: %+v", after)
	}

	newData := []byte("arrived")
	second := simulation.Plan{ID: "route-2", Group: "route", Command: entity.Command{
		Kind: entity.SetComponent, Target: target, Key: "route",
		Component:           entity.Component{Public: true, Data: []byte("second")},
		ExpectedViewVersion: after.Version,
	}, Timers: []simulation.TimedCommand{{
		At: start.Add(350 * time.Millisecond), Command: entity.Command{
			Kind: entity.MoveAndSetComponent, Target: target,
			Vector: foundation.Vec2{X: 9}, Key: "route",
			Component: entity.Component{Public: true, Data: newData},
		},
	}}}
	requireError(t, adapter.SubmitPlan(ctx, second), nil)
	newData[0] = 'X'
	requireError(t, adapter.SubmitPlan(ctx, first), nil)
	requireError(t, adapter.SubmitPlan(ctx, second), profile.ErrConflict)
	third := first
	third.ID = "route-3"
	requireError(t, adapter.SubmitPlan(ctx, third), profile.ErrCapacity)
	bad = first
	bad.Group = "other"
	requireError(t, adapter.SubmitPlan(ctx, bad), profile.ErrConflict)

	for range 2 {
		requireError(t, adapter.Advance(ctx), nil)
	}
	if view := position(t, adapter, target); view.Position.X != 0 || string(view.Components["route"]) != "second" {
		t.Fatalf("old timer fired after replacement or replay: %+v", view)
	}
	requireError(t, adapter.SubmitPlan(ctx, first), nil)
	for range 2 {
		requireError(t, adapter.Advance(ctx), nil)
	}
	if view := position(t, adapter, target); view.Position.X != 9 || string(view.Components["route"]) != "arrived" {
		t.Fatalf("current timer was lost or aliased caller memory: %+v", view)
	}
}
