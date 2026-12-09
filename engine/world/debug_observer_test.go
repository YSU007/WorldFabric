package world_test

import (
	"context"
	"errors"
	"math"
	"slices"
	"sync"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/runtimeevents"
)

func TestDebugObserverReconcilesRuntimeMembershipAndConfiguration(t *testing.T) {
	ctx := context.Background()
	cfg := config("map", "base")
	cfg.DebugObserverLimit = 1
	cfg.GhostMargin = 5
	kernel, err := world.New(world.Config{ID: "observed", CaptureLifecycle: true, Spaces: []world.SpaceConfig{cfg}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("map")
	player := spawn(t, space, entity.Spec{Kind: "player", Position: foundation.Vec2{X: -1}})
	visible := spawn(t, space, entity.Spec{Kind: "visible", Position: foundation.Vec2{X: 1}})
	spawn(t, space, entity.Spec{Kind: "private", Position: foundation.Vec2{X: 1}})
	newTarget := spawn(t, space, entity.Spec{Kind: "visible", Position: foundation.Vec2{X: 3}})
	applyPlan(t, space, "observer-split", 1, divided(0))
	defaults := world.ObserverConfiguration{Shape: world.ObserverCircle, Radius: 2, Hysteresis: 2, MaxEntities: 3, Enabled: true}
	policy := func(candidate world.EntityInspection) bool { return candidate.Kind == "visible" }
	anchor := world.ObserverAnchor{Target: player}
	observer, err := space.NewDebugObserver(ctx, anchor, defaults, policy)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(observer.Close)
	assertMembership := func(got world.DebugObserverSnapshot, revision uint64, want ...foundation.EntityID) {
		t.Helper()
		if got.Revision != revision || !slices.Equal(got.Membership, want) || got.Defaults != defaults || got.SampledAt.IsZero() {
			t.Fatalf("membership=%+v want revision=%d IDs=%v", got, revision, want)
		}
	}
	initial, err := observer.Inspect()
	if err != nil {
		t.Fatal(err)
	}
	assertMembership(initial, 1, visible)
	if _, err = space.NewDebugObserver(ctx, anchor, defaults, policy); !errors.Is(err, world.ErrDebugObserverLimit) {
		t.Fatalf("debug quota returned %v", err)
	}
	move := func(id foundation.EntityID, x, y float64) {
		t.Helper()
		if err := space.Apply(ctx, entity.Command{Kind: entity.Move, Target: id, Vector: foundation.Vec2{X: x, Y: y}}); err != nil {
			t.Fatal(err)
		}
	}
	move(visible, 2, 0)
	sample, err := observer.Sample(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	assertMembership(sample.DebugObserverSnapshot, 1, visible)
	move(visible, 4, 0)
	sample, err = observer.Sample(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	assertMembership(sample.DebugObserverSnapshot, 1)
	if len(sample.Frame.Changes) != 1 || sample.Frame.Changes[0].Kind != interest.Leave {
		t.Fatalf("expected real leave in sample %+v", sample.Frame)
	}
	rectangle := world.ObserverConfiguration{Shape: world.ObserverRectangle, Width: 12, Height: 1, Hysteresis: 1, MaxEntities: 1, Enabled: true}
	configured, err := observer.Configure(ctx, 1, &rectangle)
	if err != nil {
		t.Fatal(err)
	}
	assertMembership(configured.DebugObserverSnapshot, 2, newTarget)
	if !configured.Overridden || configured.Effective != rectangle || len(configured.Frame.Changes) != 1 ||
		configured.Frame.Changes[0].Kind != interest.Enter {
		t.Fatalf("expected actual enter and rectangle revision %+v", configured)
	}
	move(newTarget, 3, 1.25)
	sample, err = observer.Sample(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	assertMembership(sample.DebugObserverSnapshot, 2, newTarget)
	move(newTarget, 3, 1.75)
	sample, err = observer.Sample(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(sample.Membership, []foundation.EntityID{visible}) {
		t.Fatalf("nearest visible member under rectangle cap %+v", sample)
	}
	bad := rectangle
	bad.Width = math.NaN()
	if _, err = observer.Configure(ctx, 2, &bad); !errors.Is(err, world.ErrObserverConfig) {
		t.Fatalf("invalid geometry returned %v", err)
	}
	if _, err = observer.Configure(ctx, 1, nil); !errors.Is(err, world.ErrObserverRevision) {
		t.Fatalf("stale revision returned %v", err)
	}
	disabled := rectangle
	disabled.Enabled = false
	configured, err = observer.Configure(ctx, 2, &disabled)
	if err != nil {
		t.Fatal(err)
	}
	assertMembership(configured.DebugObserverSnapshot, 3)
	move(visible, 1, 0)
	configured, err = observer.Configure(ctx, 3, nil)
	if err != nil || configured.Overridden || configured.Effective != defaults {
		t.Fatalf("reset defaults %+v %v", configured, err)
	}
	assertMembership(configured.DebugObserverSnapshot, 4, visible)
	configured, err = observer.Sample(ctx, true)
	if err != nil || !configured.Frame.Reset || len(configured.Frame.Changes) != 1 {
		t.Fatalf("resync %+v %v", configured, err)
	}
	if observed, ok := space.DebugObserver(initial.ID); !ok || observed != observer {
		t.Fatal("registered observer not discoverable")
	}
	observer.Close()
	if len(space.DebugObserverIDs()) != 0 {
		t.Fatal("closed observer retained in registry")
	}
	if _, err = observer.Sample(ctx, false); !errors.Is(err, world.ErrObserverClosed) {
		t.Fatalf("closed observer sampled %v", err)
	}
	if replacement, err := space.NewDebugObserver(ctx, anchor, defaults, policy); err != nil {
		t.Fatalf("close failed to release quota %v", err)
	} else {
		replacement.Close()
	}
	events := space.ReadLifecycleEvents(runtimeevents.Cursor{}, 256, runtimeevents.Filter{})
	counts := map[string]int{}
	for _, event := range events.Events {
		if event.ObserverID == initial.ID && event.ObserverEntity == player && event.ObservationRevision != 0 {
			counts[event.Type]++
		}
	}
	for _, kind := range []string{runtimeevents.ObserverCreated, runtimeevents.ObserverConfigurationChanged,
		runtimeevents.ObserverConfigurationRejected, runtimeevents.ObserverEnabled, runtimeevents.ObserverDisabled,
		runtimeevents.AOIEntered, runtimeevents.AOILeft, runtimeevents.ObserverResynced, runtimeevents.ObserverClosed} {
		if counts[kind] == 0 {
			t.Errorf("missing linked runtime event %s", kind)
		}
	}
}

func TestDebugObserverConcurrentConfigurationRejectsStaleRevision(t *testing.T) {
	ctx := context.Background()
	cfg := config("map", "base")
	cfg.DebugObserverLimit = 1
	kernel, err := world.New(world.Config{ID: "concurrent", Spaces: []world.SpaceConfig{cfg}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("map")
	defaults := world.ObserverConfiguration{Shape: world.ObserverCircle, Radius: 3, MaxEntities: 2, Enabled: true}
	observer, err := space.NewDebugObserver(ctx, world.ObserverAnchor{}, defaults, func(world.EntityInspection) bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Close()
	var ready sync.WaitGroup
	ready.Add(2)
	outcomes := make(chan error, 2)
	for _, radius := range []float64{5, 7} {
		go func() {
			draft := defaults
			draft.Radius = radius
			ready.Done()
			ready.Wait()
			_, err := observer.Configure(ctx, 1, &draft)
			outcomes <- err
		}()
	}
	var successes, conflicts int
	for range 2 {
		err := <-outcomes
		if err == nil {
			successes++
		} else if errors.Is(err, world.ErrObserverRevision) {
			conflicts++
		} else {
			t.Fatal(err)
		}
	}
	snapshot, err := observer.Inspect()
	if err != nil || successes != 1 || conflicts != 1 || snapshot.Revision != 2 {
		t.Fatalf("concurrent mutation committed incorrectly %+v %d/%d %v", snapshot, successes, conflicts, err)
	}
}
