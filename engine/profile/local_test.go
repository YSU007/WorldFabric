package profile_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
)

var testBounds = foundation.Bounds{
	Min: foundation.Vec2{X: -32, Y: -32},
	Max: foundation.Vec2{X: 32, Y: 32},
}

func runtimeFixture(t *testing.T, eventLimit int, options ...profile.LocalOption) (*profile.Local, *world.Space, time.Time) {
	t.Helper()
	w, err := world.New(world.Config{ID: "world", Spaces: []world.SpaceConfig{
		{ID: "space", Cell: "cell", Bounds: testBounds, ChunkSize: 4, IndexSize: 4, TickInterval: 100 * time.Millisecond, EventLimit: eventLimit},
	}})
	if err != nil {
		t.Fatal(err)
	}
	space, ok := w.Space("space")
	if !ok {
		t.Fatal("fixture Space is missing")
	}
	start := time.Unix(1_000, 0)
	local, err := profile.NewLocal(space, start, options...)
	if err != nil {
		t.Fatal(err)
	}
	return local, space, start
}

func spawn(t *testing.T, runtime profile.Runtime, spec entity.Spec) foundation.EntityID {
	t.Helper()
	id, err := runtime.Spawn(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func requireError(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("error = %v, want %v", got, want)
	}
}

func position(t *testing.T, runtime profile.Runtime, id foundation.EntityID) entity.View {
	t.Helper()
	view, err := runtime.View(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return view
}

func TestLocalConcurrentApplyReusesSuccessfulReceipt(t *testing.T) {
	runtime, _, _ := runtimeFixture(t, 4)
	ctx := context.Background()
	target := spawn(t, runtime, entity.Spec{Kind: "actor"})
	before := position(t, runtime, target)
	command := entity.Command{Kind: entity.Move, Target: target, Vector: foundation.Vec2{X: 9}, ExpectedViewVersion: before.Version}
	var callers sync.WaitGroup
	for range 24 {
		callers.Add(1)
		go func() {
			defer callers.Done()
			if err := runtime.Apply(ctx, "move", command); err != nil {
				t.Error(err)
			}
		}()
	}
	callers.Wait()
	after := position(t, runtime, target)
	if after.Version != before.Version+1 || after.Position.X != 9 {
		t.Fatalf("move modified the authoritative view an unexpected number of times: before %+v after %+v", before, after)
	}
	different := command
	different.ExpectedViewVersion = after.Version
	requireError(t, runtime.Apply(ctx, "move", different), profile.ErrConflict)
	different = command
	different.Kind = 0
	requireError(t, runtime.Apply(ctx, "move", different), profile.ErrConflict)

	another := spawn(t, runtime, entity.Spec{Kind: "actor"})
	command.Target = another
	requireError(t, runtime.Apply(ctx, "move", command), nil)
}

func TestLocalReceiptCapacityRejectsNewWorkAndKeepsReplay(t *testing.T) {
	runtime, _, _ := runtimeFixture(t, 1, profile.WithReceiptLimit(1))
	ctx := context.Background()
	target := spawn(t, runtime, entity.Spec{Kind: "actor"})
	bad := entity.Command{Kind: entity.Move, Target: target, Vector: foundation.Vec2{X: 40}}
	requireError(t, runtime.Apply(ctx, "same", bad), world.ErrOutOfWorld)

	good := bad
	good.Vector = foundation.Vec2{X: 4}
	requireError(t, runtime.Apply(ctx, "same", good), nil)
	requireError(t, runtime.Apply(ctx, "fresh", good), profile.ErrCapacity)
	requireError(t, runtime.Apply(ctx, "same", good), nil)
	requireError(t, runtime.Apply(ctx, "same", bad), profile.ErrConflict)
	if after := position(t, runtime, target); after.Position.X != 4 {
		t.Fatalf("unexpected position %+v", after.Position)
	}
}

func TestLocalSchedulesOnAbsoluteClockWithBoundedAdmission(t *testing.T) {
	runtime, _, start := runtimeFixture(t, 1)
	ctx := context.Background()
	target := spawn(t, runtime, entity.Spec{Kind: "actor"})
	due := start.Add(150 * time.Millisecond)
	command := entity.Command{Kind: entity.Move, Target: target, Vector: foundation.Vec2{X: 4}}
	requireError(t, runtime.Schedule(ctx, "id", due, command), nil)
	requireError(t, runtime.Schedule(ctx, "next", due.Add(time.Second), command), simulation.ErrQueueFull)
	requireError(t, runtime.Schedule(ctx, "id", due.In(time.FixedZone("offset", 3600)), command), nil)
	requireError(t, runtime.Apply(ctx, "id", entity.Command{Kind: entity.SetComponent, Target: target,
		Key: "kind", Component: entity.Component{Public: true, Data: []byte("actor")}}), nil)

	requireError(t, runtime.Advance(ctx), nil)
	if after := position(t, runtime, target); after.Position.X != 0 {
		t.Fatalf("event ran before its deadline: %+v", after)
	}
	requireError(t, runtime.Advance(ctx), nil)
	if after := position(t, runtime, target); after.Position.X != 4 {
		t.Fatalf("event did not run on the first eligible tick: %+v", after)
	}
	requireError(t, runtime.Schedule(ctx, "next", due.Add(time.Second), command), nil)
	requireError(t, runtime.Schedule(ctx, "id", due, command), nil)
	requireError(t, runtime.Schedule(ctx, "id", start, command), profile.ErrConflict)
	requireError(t, runtime.Schedule(ctx, "elapsed", due, command), simulation.ErrDeadline)
	requireError(t, runtime.Schedule(ctx, "overflow", start.AddDate(500, 0, 0), command), simulation.ErrDeadline)
}

func TestLocalReportsFailedEventAfterAdvancing(t *testing.T) {
	runtime, space, start := runtimeFixture(t, 4)
	ctx := context.Background()
	target := spawn(t, runtime, entity.Spec{Kind: "actor"})
	before := position(t, runtime, target)
	first := entity.Command{Kind: entity.Move, Target: target, Vector: foundation.Vec2{X: 3}, ExpectedViewVersion: before.Version}
	next := first
	next.Vector.X = 5
	deadline := start.Add(time.Millisecond)
	requireError(t, runtime.Schedule(ctx, "future-move", deadline, first), nil)
	requireError(t, runtime.Apply(ctx, "new-position", next), nil)
	requireError(t, runtime.Advance(ctx), entity.ErrVersionConflict)
	if tick, now := space.Time(); tick != 1 || now != foundation.SimTime(100*time.Millisecond) {
		t.Fatalf("failed event rolled back the tick: %d %v", tick, now)
	}
	requireError(t, runtime.Schedule(ctx, "future-move", deadline, first), nil)
	requireError(t, runtime.Advance(ctx), nil)
	if after := position(t, runtime, target); after.Position.X != 5 {
		t.Fatalf("stale event changed position: %+v", after)
	}
}

func TestLocalPublicReadsDoNotLeakOrAliasEntities(t *testing.T) {
	runtime, _, _ := runtimeFixture(t, 4)
	ctx := context.Background()
	original := []byte("public")
	target := spawn(t, runtime, entity.Spec{Kind: "actor", Components: map[string]entity.Component{
		"notice": {Public: true, Data: original},
		"secret": {Data: []byte("private")},
	}})
	original[0] = 'X'
	region, err := interest.Rectangle(testBounds)
	if err != nil {
		t.Fatal(err)
	}
	views, err := runtime.Query(ctx, region)
	if err != nil || len(views) != 1 || len(views[0].Components) != 1 || string(views[0].Components["notice"]) != "public" {
		t.Fatalf("public query = %+v, %v", views, err)
	}
	views[0].Components["notice"][0] = 'Z'
	view := position(t, runtime, target)
	if len(view.Components) != 1 || string(view.Components["notice"]) != "public" {
		t.Fatalf("public view = %+v", view)
	}
	view.Components["notice"][0] = 'Y'
	if after := position(t, runtime, target); string(after.Components["notice"]) != "public" {
		t.Fatalf("modifying the view changed authoritative data: %+v", after)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if view, err := runtime.View(canceled, target); view.ID != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled view = %+v, %v", view, err)
	}
	if views, err := runtime.Query(canceled, region); views != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled query = %+v, %v", views, err)
	}
	if _, err := runtime.View(ctx, target+1); !errors.Is(err, entity.ErrNotFound) {
		t.Fatalf("missing entity error = %v", err)
	}
}

func TestLocalCandidatesUnionAndKindLifecycle(t *testing.T) {
	runtime, space, _ := runtimeFixture(t, 4)
	ctx := context.Background()
	left := foundation.Bounds{Min: foundation.Vec2{X: -4, Y: -4}, Max: foundation.Vec2{}}
	right := foundation.Bounds{Min: foundation.Vec2{}, Max: foundation.Vec2{X: 4, Y: 4}}
	target := spawn(t, runtime, entity.Spec{Kind: "city"})
	outside := spawn(t, runtime, entity.Spec{Kind: "troop", Position: foundation.Vec2{X: 12}})
	spawn(t, runtime, entity.Spec{Kind: "city", Position: foundation.Vec2{X: 2, Y: -2}})
	localTroop := spawn(t, runtime, entity.Spec{Kind: "troop", Position: foundation.Vec2{X: 2, Y: 2}})

	regions := []foundation.Bounds{left, right}
	check := func(want ...foundation.EntityID) {
		t.Helper()
		views, err := runtime.QueryCandidates(ctx, regions, "troop")
		requireError(t, err, nil)
		if len(views) != len(want) {
			t.Fatalf("candidates = %+v, want %v", views, want)
		}
		for i, id := range want {
			if views[i].ID != id {
				t.Fatalf("candidates = %+v, want %v", views, want)
			}
		}
	}
	check(target, outside, localTroop)
	requireError(t, runtime.Apply(ctx, "despawn", entity.Command{Target: outside, Kind: entity.Despawn}), nil)
	check(target, localTroop)
	requireError(t, runtime.Apply(ctx, "move", entity.Command{Target: localTroop, Kind: entity.Move, Vector: foundation.Vec2{X: 16}}), nil)
	check(target, localTroop)

	region, err := interest.Rectangles(regions...)
	requireError(t, err, nil)
	views, err := space.QueryCell(space.Cell(), region)
	requireError(t, err, nil)
	if len(views) != 1 || views[0].ID != target {
		t.Fatalf("closed region intersection duplicated or leaked entities: %+v", views)
	}
}
