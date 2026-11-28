package authority

import (
	"context"
	"errors"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestStickyBalanceOffloadFencesPositionJobAndWorldWriters(t *testing.T) {
	ctx := context.Background()
	kv := authoritykv.NewMemory()
	store, west, child := openStickyBalanceTestStore(t, kv)
	westActor, childActor := memberIdentity(west), memberIdentity(child)
	retained := createAt(t, store, westActor, 2)
	transferred := addTimer(t, store, westActor, createAt(t, store, westActor, 8))
	top := prepareStickyBalanceTestSplit(t, store, west, child)
	job := readStickyBalanceTestJob(t, store)

	if _, err := OpenStickyResizeTopology(ctx, kv, "sticky-balance-test", stickyBoundaryShape(), nil); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("resize-only writer opened the balance namespace: %v", err)
	}
	legacy, err := New(kv, "sticky-balance-test")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.Commit(ctx, westActor, retained, Update{State: retained.State}); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("legacy writer bypassed the pinned placement mode: %v", err)
	}

	move := func(r Record, offer StickyBalanceProgress) Migration {
		return Migration{ID: OffloadMigrationID(StickyBalanceMigrationID(offer.Revision, r.Authority.Entity)),
			Target: childActor, TargetCell: child.Cell, GeometryVersion: top.GeometryVersion, Destination: r.State}
	}
	if _, err := store.BeginStickyBalanceOffload(ctx, westActor, retained, move(retained, job), job.Revision); !errors.Is(err, ErrConflict) {
		t.Fatalf("automatic split imported an entity outside the child: %v", err)
	}
	if _, err := store.Begin(ctx, westActor, transferred, move(transferred, job)); !errors.Is(err, ErrConflict) {
		t.Fatalf("manual offload used a reserved automatic migration ID: %v", err)
	}
	if _, err := store.ContinueStickyBalance(ctx, nil, job, retained.Authority.Entity, false); err != nil {
		t.Fatal(err)
	}
	if _, err := store.BeginStickyBalanceOffload(ctx, westActor, transferred, move(transferred, job), job.Revision); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale generation began offload: %v", err)
	}
	job = readStickyBalanceTestJob(t, store)
	request := move(transferred, job)
	if _, err := store.BeginStickyBalanceOffload(ctx, westActor, transferred, request, job.Revision); err != nil {
		t.Fatal(err)
	}
	if err := store.CancelTopology(ctx, job.Plan.ID); !errors.Is(err, ErrFrozen) {
		t.Fatalf("cancellation released an in-flight migration slot: %v", err)
	}
	for _, stage := range []Stage{Frozen, Transferring, TargetReady, Committed} {
		actor := westActor
		if stage == TargetReady {
			actor = childActor
		}
		advance(t, store, actor, transferred.Authority.Entity, request.ID, stage)
	}
	active := storedRecord(t, store, transferred.Authority.Entity)
	if active.Authority.Node != child.Node || active.Authority.Epoch != transferred.Authority.Epoch+1 ||
		active.Fencing == transferred.Fencing || active.State.Position != transferred.State.Position ||
		!sameTimers(active.Timers, transferred.Timers) {
		t.Fatalf("automatic move corrupted authority or state: before=%+v after=%+v", transferred, active)
	}
	if _, err := store.Commit(ctx, westActor, transferred, Update{State: transferred.State, Timers: transferred.Timers}); !errors.Is(err, ErrFenced) {
		t.Fatalf("old owner accepted a write after automatic transfer: %v", err)
	}
	if err := store.CancelTopology(ctx, job.Plan.ID); err != nil {
		t.Fatal(err)
	}
	if err := store.CancelTopology(ctx, job.Plan.ID); err != nil {
		t.Fatalf("lost cancellation response could not be replayed: %v", err)
	}
	assertTopologyVersion(t, store, top.Version)
	if _, err := store.TopologyProgress(ctx); !errors.Is(err, ErrNotFound) {
		t.Fatalf("canceled redistribution was still present: %v", err)
	}
}

func TestStickyBalanceDrainAdmissionRacesBirthAndIncomingOffload(t *testing.T) {
	ctx := context.Background()
	for _, incoming := range []bool{false, true} {
		name := "birth"
		if incoming {
			name = "incoming"
		}
		t.Run(name, func(t *testing.T) {
			backend := &stickyResizePublicationKV{
				stickyBoundaryTestKV: &stickyBoundaryTestKV{Memory: authoritykv.NewMemory()},
			}
			store, west, child := openStickyBalanceTestStore(t, backend)
			westActor, childActor := memberIdentity(west), memberIdentity(child)
			top, err := store.ApplyStickyGeometry(ctx, stickyResizeSplit())
			if err != nil {
				t.Fatal(err)
			}
			sample, err := store.TopologyState(ctx)
			if err != nil {
				t.Fatal(err)
			}
			plan := stickyResizeMerge()
			spec := entity.Spec{Kind: "npc", Position: foundation.Vec2{X: 8}}
			key := SpawnKey{Scope: "balance-race", ID: "old-birth"}
			spawned, _, err := store.CreateKeyed(ctx, childActor, key, spec)
			if err != nil {
				t.Fatal(err)
			}
			existingWest := createAt(t, store, westActor, 2)
			hook := func() {
				if _, err := store.StartStickyBalance(ctx, nil, plan, child.Cell, west.Cell,
					sample.Revision, []mesh.Member{child, west}); err != nil {
					t.Fatal(err)
				}
			}
			if incoming {
				backend.beforeRevision = hook
				request := Migration{ID: OffloadMigrationID("race-incoming"), Target: childActor, TargetCell: child.Cell,
					GeometryVersion: top.GeometryVersion, Destination: existingWest.State}
				if _, err := store.Begin(ctx, westActor, existingWest, request); !errors.Is(err, ErrFrozen) {
					t.Fatalf("stale incoming CAS crossed drain admission: %v", err)
				}
			} else {
				backend.beforePlain = hook
				if _, err := store.Create(ctx, childActor, spec); !errors.Is(err, ErrFrozen) {
					t.Fatalf("stale create CAS crossed drain admission: %v", err)
				}
			}
			progress, err := store.TopologyProgress(ctx)
			if err != nil || progress.ID != plan.ID || progress.Phase != "draining" || progress.StartedAt.IsZero() {
				t.Fatalf("merge drain missing from operator progress: %+v %v", progress, err)
			}
			if _, _, err := store.CreatePendingJoin(ctx, childActor, SpawnKey{Scope: key.Scope, ID: "new-join"},
				spec, time.Now(), time.Minute); !errors.Is(err, ErrFrozen) {
				t.Fatalf("pending join created new authority into drain: %v", err)
			}
			replay, replayed, err := store.CreateKeyed(ctx, childActor, key, spec)
			if err != nil || !replayed || replay.Authority.Entity != spawned.Authority.Entity {
				t.Fatalf("already committed keyed birth did not replay during drain: %+v %t %v", replay, replayed, err)
			}
			if err := store.CancelTopology(ctx, plan.ID); err != nil {
				t.Fatal(err)
			}
			if _, err := store.ApplyStickyGeometry(ctx, plan); !errors.Is(err, ErrTopologyCanceled) {
				t.Fatalf("canceled merge reused its canonical ChangeID: %v", err)
			}
			if _, err := store.Create(ctx, childActor, spec); err != nil {
				t.Fatalf("canceled drain kept rejecting birth: %v", err)
			}
			assertTopologyVersion(t, store, top.Version)
		})
	}
}
