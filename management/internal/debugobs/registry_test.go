package debugobs

import (
	"context"
	"errors"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	v1 "distributed_world_engine/management/v1"
)

func TestExpiredLeaseReadAndComparisonWaitAreBounded(t *testing.T) {
	// Leave the entry present as if its cleanup callback is waiting to run.
	registry := &Registry{leases: map[leaseKey]*lease{{"space", 2}: {expiry: time.Now().Add(-time.Second)}}}
	if _, err := registry.Inspect(context.Background(), "space", 2, "test"); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("retained expired cursor read: %v", err)
	}
	if ids, err := registry.IDs(context.Background(), "space", 0); err != nil || len(ids) != 0 {
		t.Fatalf("retained expired cursor listed: %v %v", ids, err)
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	readCtx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	if _, err := registry.Inspect(readCtx, "space", 2, "test"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("cursor read ignored its deadline: %v", err)
	}
	controlCtx, stop := context.WithTimeout(context.Background(), time.Millisecond)
	defer stop()
	if _, err := registry.Manage(controlCtx, v1.ControlScope{}, v1.DebugObserverCommand{}, nil, "test"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("configuration ignored its queue deadline: %v", err)
	}
}

func TestPeriodicObserverSlotsAndRevisionAreIndependent(t *testing.T) {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	registry := NewRegistry(ctx, 10*time.Second)
	create := diagnosticFactory(t)
	scope := v1.ControlScope{InstanceID: "periodic", WorldID: "test", SpaceID: "space"}
	periodic := v1.DebugObserverConfiguration{Shape: "circle", Radius: 4, MaxEntities: 8, Enabled: true, UpdateIntervalMS: 250}
	position := foundation.Vec2{}
	command := v1.DebugObserverCommand{Action: v1.ObserverCreate, Position: &position, Configuration: &periodic}
	var first v1.DebugObserverReceipt
	for _, name := range []string{"one", "two", "three", "four"} {
		command.RequestID = name
		receipt, err := registry.Manage(ctx, scope, command, create, "test")
		if err != nil || receipt.Observer == nil || receipt.Observer.Effective.UpdateIntervalMS != 250 {
			t.Fatalf("admit periodic lease: %+v %v", receipt, err)
		}
		if first.Observer == nil {
			first = receipt
		}
	}
	command.RequestID = "manual"
	if _, err := registry.Manage(ctx, scope, command, create, "test"); !errors.Is(err, v1.ErrBudget) {
		t.Fatalf("periodic quota admitted fifth lease: %v", err)
	}
	manual := periodic
	manual.UpdateIntervalMS = 0
	command.Configuration = &manual
	fifth, err := registry.Manage(ctx, scope, command, create, "test")
	if err != nil || fifth.Observer == nil {
		t.Fatalf("independent manual lease not admitted: %+v %v", fifth, err)
	}
	change := v1.DebugObserverCommand{Action: v1.ObserverConfigure, ID: fifth.ID, ExpectedRevision: 2, Configuration: &periodic}
	if _, err := registry.Manage(ctx, scope, change, create, "test"); !errors.Is(err, world.ErrObserverRevision) {
		t.Fatalf("quota masked stale revision: %v", err)
	}
	change.ExpectedRevision = 1
	if _, err := registry.Manage(ctx, scope, change, create, "test"); !errors.Is(err, v1.ErrBudget) {
		t.Fatalf("quota did not deny rescheduling a manual lease: %v", err)
	}
	disabled := periodic
	disabled.Enabled = false
	_, err = registry.Manage(ctx, scope, v1.DebugObserverCommand{Action: v1.ObserverConfigure, ID: first.ID,
		ExpectedRevision: 1, Configuration: &disabled}, create, "test")
	if err != nil {
		t.Fatal(err)
	}
	fifth, err = registry.Manage(ctx, scope, change, create, "test")
	if err != nil || fifth.Observer == nil || fifth.Observer.Revision != 2 {
		t.Fatalf("freed cadence slot was not reusable: %+v %v", fifth, err)
	}
}

func TestPeriodicObserverExpiresAfterPublishingRealSamples(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	registry := NewRegistry(ctx, 900*time.Millisecond)
	scope := v1.ControlScope{InstanceID: "periodic", WorldID: "test", SpaceID: "space"}
	position := foundation.Vec2{}
	config := v1.DebugObserverConfiguration{Shape: "circle", Radius: 4, MaxEntities: 8, Enabled: true, UpdateIntervalMS: 250}
	command := v1.DebugObserverCommand{Action: v1.ObserverCreate, RequestID: "expires", Position: &position, Configuration: &config}
	receipt, err := registry.Manage(ctx, scope, command, diagnosticFactory(t), "test")
	if err != nil {
		t.Fatal(err)
	}
	ticker := time.NewTicker(15 * time.Millisecond)
	defer ticker.Stop()
	var sampled bool
	for {
		select {
		case <-ctx.Done():
			t.Fatal("periodic observer did not expire")
		case <-ticker.C:
			state, err := registry.Inspect(ctx, scope.SpaceID, receipt.ID, "test")
			if errors.Is(err, v1.ErrNotFound) {
				if !sampled {
					t.Fatal("periodic observer expired without publishing a later sample")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if state.SampledAt.After(receipt.Observer.SampledAt) {
				sampled = true
			}
		}
	}
}

func diagnosticFactory(t *testing.T) Factory {
	t.Helper()
	kernel, err := world.New(world.Config{ID: "test", Spaces: []world.SpaceConfig{{
		ID: "space", Cell: "one", Bounds: foundation.Bounds{Min: foundation.Vec2{X: -16, Y: -16},
			Max: foundation.Vec2{X: 16, Y: 16}}, ChunkSize: 4, IndexSize: 2, TickInterval: time.Second, EventLimit: 8, DebugObserverLimit: 6,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("space")
	return func(ctx context.Context, anchor world.ObserverAnchor, config world.ObserverConfiguration) (Cursor, error) {
		return space.NewDebugObserver(ctx, anchor, config, func(world.EntityInspection) bool { return true })
	}
}
