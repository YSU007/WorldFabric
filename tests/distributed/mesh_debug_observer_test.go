package distributed_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/profilemesh"
)

func TestMeshRuntimeDebugProjectionAcrossActualWorkers(t *testing.T) {
	c := startAuthorityCluster(t)
	runtime, err := profilemesh.New(c.config, []string{c.west, c.east}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	focus := c.spawn(c.west, "debug-focus", -1)
	opposite := c.spawn(c.east, "debug-visible", 2)
	filtered := c.spawn(c.east, "debug-hidden", 1)
	anchor := world.ObserverAnchor{Target: focus.Entity}
	defaults := world.ObserverConfiguration{Shape: world.ObserverCircle, Radius: 4, Hysteresis: 3, Enabled: true, MaxEntities: 8}
	var cursor *profile.DebugProjection
	waitFor(t, c.ctx, "complete cross-Worker public region for a Debug Observer", func(ctx context.Context) error {
		projection, err := profile.NewDebugProjection(ctx, runtime, 1, anchor, defaults, 20, func(view entity.View) bool {
			return view.Kind != "debug-hidden"
		}, nil)
		if err != nil {
			return err
		}
		sample, err := projection.InspectContext(ctx)
		if err != nil || !slices.Contains(sample.Membership, focus.Entity) || !slices.Contains(sample.Membership, opposite.Entity) {
			projection.Close()
			return fmt.Errorf("complete opposite-Worker membership unavailable: %+v %v", sample, err)
		}
		if len(sample.Membership) != 2 || slices.Contains(sample.Membership, filtered.Entity) || sample.Revision != 1 {
			t.Fatalf("actual debug visibility/start revision: %+v", sample)
		}
		cursor = projection
		return nil
	})
	defer cursor.Close()
	assertSample := func(target foundation.EntityID, want bool) world.DebugObservation {
		t.Helper()
		var accepted world.DebugObservation
		waitFor(t, c.ctx, "observed diagnostic membership after real World command", func(ctx context.Context) error {
			sample, err := cursor.Sample(ctx, false)
			if err != nil {
				return err
			}
			if slices.Contains(sample.Membership, target) != want {
				return fmt.Errorf("unexpected membership %+v", sample.Membership)
			}
			accepted = sample
			return nil
		})
		return accepted
	}
	// +5 is outside the circle's entry range centered at -1 but still
	// inside the exit range. A fresh Observer must exclude that entity.
	c.awaitCommand(c.east, moveRequest("debug-projection-use-hysteresis", opposite.Entity, 5))
	waitFor(t, c.ctx, "actual public entity has moved into the hysteresis band", func(ctx context.Context) error {
		view, err := runtime.View(ctx, opposite.Entity)
		if err != nil || view.Position.X != 5 {
			return fmt.Errorf("hysteresis movement is not yet observed: %+v %v", view.Position, err)
		}
		return nil
	})
	assertSample(opposite.Entity, true)
	waitFor(t, c.ctx, "fresh Debug Observer excludes a previous member now in the hysteresis-only band", func(ctx context.Context) error {
		fresh, err := profile.NewDebugProjection(ctx, runtime, 2, anchor, defaults, 20, func(view entity.View) bool {
			return view.Kind != "debug-hidden"
		}, nil)
		if err != nil {
			return err
		}
		snapshot, err := fresh.InspectContext(ctx)
		fresh.Close()
		if err != nil || slices.Contains(snapshot.Membership, opposite.Entity) {
			return fmt.Errorf("fresh cursor included the hysteresis-only member: %+v %v", snapshot, err)
		}
		return nil
	})
	c.awaitCommand(c.east, moveRequest("debug-projection-leave-outer", opposite.Entity, 8))
	left := assertSample(opposite.Entity, false)
	if left.MembershipWindow.Left != 1 || !slices.ContainsFunc(left.Frame.Changes, func(change interest.Change) bool {
		return change.ID == opposite.Entity && change.Kind == interest.Leave
	}) {
		t.Fatalf("actual departure was not reconciled: %+v", left)
	}
	rectangle := world.ObserverConfiguration{Shape: world.ObserverRectangle, Width: 24, Height: 4, Enabled: true, MaxEntities: 8}
	updated, err := cursor.Configure(c.ctx, 1, &rectangle)
	if err != nil || updated.Revision != 2 || !updated.Overridden || !slices.Contains(updated.Membership, opposite.Entity) {
		t.Fatalf("real rectangular override: %+v %v", updated, err)
	}
	if _, err := cursor.Configure(c.ctx, 1, nil); !errors.Is(err, world.ErrObserverRevision) {
		t.Fatalf("a stale revision changed the projection: %v", err)
	}
	moved := c.awaitCommand(c.west, moveRequest("debug-projection-migrate-anchor", focus.Entity, 3))
	requireAuthority(t, moved, focus.Entity, "east", focus.Epoch+1)
	waitFor(t, c.ctx, "Debug Observer follows its authoritative entity after handoff", func(ctx context.Context) error {
		sample, err := cursor.Sample(ctx, true)
		if err != nil {
			return err
		}
		if sample.Center.X != 3 || !sample.Frame.Reset || sample.Revision != 2 ||
			len(sample.Membership) != 2 || !slices.Contains(sample.Membership, focus.Entity) || !slices.Contains(sample.Membership, opposite.Entity) {
			return fmt.Errorf("migrated Observer sample: %+v", sample)
		}
		return nil
	})
	disabled := rectangle
	disabled.Enabled = false
	disabledSample, err := cursor.Configure(c.ctx, 2, &disabled)
	if err != nil || disabledSample.Revision != 3 || len(disabledSample.Membership) != 0 {
		t.Fatalf("actual observer disable: %+v %v", disabledSample, err)
	}
	reset, err := cursor.Configure(c.ctx, 3, nil)
	if err != nil || reset.Revision != 4 || reset.Overridden || !slices.Equal(reset.Membership, []foundation.EntityID{focus.Entity}) {
		t.Fatalf("reset inherited actual defaults: %+v %v", reset, err)
	}
	if err := cursor.CloseIfRevision(4); err != nil {
		t.Fatal(err)
	}
	if _, err := cursor.Sample(c.ctx, false); !errors.Is(err, world.ErrObserverClosed) {
		t.Fatalf("disposed projection sampled the World: %v", err)
	}
	t.Log("Actual dual Worker Debug Observer witnessed hysteresis, rectangular override, anchor handoff, resync and cleanup")
}
