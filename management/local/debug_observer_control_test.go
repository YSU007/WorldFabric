package local

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/management/internal/debugobs"
	v1 "distributed_world_engine/management/v1"
)

func TestManagedDebugObserverLifetimeAndRevision(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	kernel, err := world.New(world.Config{ID: "lease-fixture", CaptureLifecycle: true, Spaces: []world.SpaceConfig{{
		ID: "map", Cell: "core", Bounds: foundation.Bounds{Min: foundation.Vec2{X: -16, Y: -16}, Max: foundation.Vec2{X: 16, Y: 16}},
		ChunkSize: 4, IndexSize: 2, TickInterval: time.Second, EventLimit: 4, DebugObserverLimit: 1,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("map")
	member, err := space.Spawn(ctx, entity.Spec{Kind: "stationary", Position: foundation.Vec2{X: 3}})
	if err != nil {
		t.Fatal(err)
	}
	backend, err := New(kernel, "test")
	if err != nil {
		t.Fatal(err)
	}
	backend.debugControl = debugobs.NewRegistry(ctx, time.Second)
	scope := v1.ControlScope{InstanceID: backend.InstanceID(), WorldID: kernel.ID(), SpaceID: space.ID()}
	cfg := v1.DebugObserverConfiguration{Shape: "circle", Radius: 1, MaxEntities: 10, Enabled: true}
	create := v1.DebugObserverCommand{Action: v1.ObserverCreate, RequestID: "first", Position: &foundation.Vec2{}, Configuration: &cfg}
	initial, err := backend.ManageDebugObserver(ctx, scope, create)
	if err != nil || initial.Observer.Revision != 1 || len(initial.Observer.Membership) != 0 {
		t.Fatalf("create %+v %v", initial, err)
	}
	retry, err := backend.ManageDebugObserver(ctx, scope, create)
	if err != nil || retry.ID != initial.ID || !retry.Observer.LeaseExpiresAt.Equal(initial.Observer.LeaseExpiresAt) {
		t.Fatalf("create retry %+v %v", retry, err)
	}
	altered := cfg
	altered.Radius = 5
	create.Configuration = &altered
	if _, err := backend.ManageDebugObserver(ctx, scope, create); !errors.Is(err, v1.ErrConflict) {
		t.Fatalf("changed retry: %v", err)
	}
	create.RequestID = "second"
	if _, err := backend.ManageDebugObserver(ctx, scope, create); !errors.Is(err, v1.ErrBudget) {
		t.Fatalf("quota: %v", err)
	}
	updated, err := backend.ManageDebugObserver(ctx, scope, v1.DebugObserverCommand{Action: v1.ObserverConfigure,
		ID: initial.ID, ExpectedRevision: 1, Configuration: &altered})
	expected := []string{strconv.FormatUint(uint64(member), 10)}
	if err != nil || updated.Observer.Revision != 2 || !slices.Equal(updated.Observer.Membership, expected) ||
		!slices.Equal(updated.Entered, expected) {
		t.Fatalf("update %+v %v", updated, err)
	}
	if _, err := backend.ManageDebugObserver(ctx, scope, v1.DebugObserverCommand{
		Action: v1.ObserverRemove, ID: initial.ID, ExpectedRevision: 1,
	}); !errors.Is(err, v1.ErrConflict) {
		t.Fatalf("stale removal: %v", err)
	}
	reset, err := backend.ManageDebugObserver(ctx, scope, v1.DebugObserverCommand{
		Action: v1.ObserverReset, ID: initial.ID, ExpectedRevision: 2,
	})
	if err != nil || reset.Observer.Revision != 3 || !slices.Equal(reset.Left, expected) || reset.Observer.Overridden {
		t.Fatalf("reset %+v %v", reset, err)
	}
	waitUntilObserversClosed(t, space)
	if _, err := backend.ManageDebugObserver(ctx, scope, create); err != nil {
		t.Fatal(err)
	}
	cancel()
	waitUntilObserversClosed(t, space)
}

func TestDebugObserverComparisonRejectsMissingAndCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	kernel, err := world.New(world.Config{ID: "lease", Spaces: []world.SpaceConfig{{
		ID: "map", Cell: "core", Bounds: foundation.Bounds{Max: foundation.Vec2{X: 8, Y: 8}},
		ChunkSize: 4, IndexSize: 2, TickInterval: time.Second, EventLimit: 4, DebugObserverLimit: 2,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	backend, err := NewWithDebugObserverControl(ctx, kernel, ProfileOptions{Name: "kernel"})
	if err != nil {
		t.Fatal(err)
	}
	scope := v1.ControlScope{InstanceID: backend.InstanceID(), WorldID: kernel.ID(), SpaceID: "map"}
	config := v1.DebugObserverConfiguration{Shape: "circle", Radius: 1, MaxEntities: 2, Enabled: true}
	create := func(request string) uint64 {
		t.Helper()
		receipt, err := backend.ManageDebugObserver(ctx, scope, v1.DebugObserverCommand{Action: v1.ObserverCreate,
			RequestID: request, Position: &foundation.Vec2{X: 4, Y: 4}, Configuration: &config})
		if err != nil {
			t.Fatal(err)
		}
		return receipt.ID
	}
	one, two := create("one"), create("two")
	space, _ := kernel.Space(scope.SpaceID)
	cursor, ok := space.DebugObserver(two)
	if !ok {
		t.Fatal("actual Runtime cursor missing")
	}
	cursor.Close()
	query := v1.DebugObserverQuery{World: scope.WorldID, Space: scope.SpaceID, Compare: []uint64{one, two}}
	if _, err := backend.DebugObservers(ctx, query); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("closed observer comparison: %v", err)
	}
	expired, stop := context.WithCancel(ctx)
	stop()
	if _, err := backend.DebugObservers(expired, query); !errors.Is(err, context.Canceled) {
		t.Fatalf("comparison ignored its context: %v", err)
	}
}

func waitUntilObserversClosed(t *testing.T, space *world.Space) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for len(space.DebugObserverIDs()) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("managed observer retained its Runtime slot")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
