package authority

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestStickyOffloadRequiresExactStateAndPreservesExistingMigrationEncoding(t *testing.T) {
	ctx := context.Background()
	geometry := mesh.Topology{Bounds: topologyBounds, Assignments: topologyAssignments(10, "one")}
	store, err := OpenStickyTopology(ctx, authoritykv.NewMemory(), "explicit-sticky-offload", geometry)
	if err != nil {
		t.Fatal(err)
	}
	west, east := testMember("one", "west", "first"), testMember("two", "east", "first")
	for _, member := range []mesh.Member{west, east} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	source, target := memberIdentity(west), memberIdentity(east)
	entity := addTimer(t, store, source, createAt(t, store, source, 4))
	request := Migration{ID: OffloadMigrationID("operator"), Target: target, TargetCell: east.Cell,
		GeometryVersion: 1, Destination: entity.State}
	wouldMove := request
	wouldMove.Destination = moving(entity.State, 5)
	if _, err := store.Begin(ctx, source, entity, wouldMove); !errors.Is(err, ErrConflict) {
		t.Fatalf("offload advanced business state: %v", err)
	}
	wouldMove.Destination.Version, wouldMove.Destination.ViewVersion = entity.State.Version, entity.State.ViewVersion
	if _, err := store.Begin(ctx, source, entity, wouldMove); !errors.Is(err, ErrConflict) {
		t.Fatalf("offload changed payload without version advance: %v", err)
	}
	wouldEditTimers := request
	wouldEditTimers.Timers = []Timer{}
	if _, err := store.Begin(ctx, source, entity, wouldEditTimers); !errors.Is(err, ErrConflict) {
		t.Fatalf("offload changed pending timers: %v", err)
	}
	ordinary := request
	ordinary.ID = "generic"
	if _, err := store.Begin(ctx, source, entity, ordinary); !errors.Is(err, ErrStickyOffloadRequired) {
		t.Fatalf("generic migration crossed into sticky mode: %v", err)
	}

	frozen, err := store.Begin(ctx, source, entity, request)
	if err != nil || frozen.Migration == nil || !frozen.Migration.IsAuthorityOffload() ||
		!reflect.DeepEqual(frozen.Migration.Timers, entity.Timers) {
		t.Fatalf("offload failed to retain its state and storage ID: %+v %v", frozen, err)
	}
	// Same-node recovery of the source aborts this pending migration. The
	// normal terminal outcome preserves the existing typed storage ID.
	west.Incarnation = "second"
	if err := store.Attach(ctx, west); err != nil {
		t.Fatal(err)
	}
	recovered, err := store.Recover(ctx, memberIdentity(west), entity.Authority.Entity)
	if err != nil || recovered.Authority.Epoch != entity.Authority.Epoch+1 || !reflect.DeepEqual(recovered.Timers, entity.Timers) {
		t.Fatalf("source recovery changed state or failed to fence old incarnation: %+v %v", recovered, err)
	}
	evidence, err := store.InspectMigration(ctx, entity.Authority.Entity, request.ID)
	if err != nil || evidence.Evidence != MigrationEvidenceTerminal || evidence.ID != request.ID ||
		evidence.Metadata == nil || evidence.Metadata.Stage != Aborted || evidence.Metadata.Source != source ||
		evidence.Metadata.Target != target {
		t.Fatalf("abort of an explicit intent was not replayable: %+v %v", evidence, err)
	}
}

func TestCoupledAuthorityRejectsExplicitOffloadID(t *testing.T) {
	ctx := context.Background()
	store, source, target := setupTopology(t, authoritykv.NewMemory())
	record := createAt(t, store, source, 2)
	request := Migration{ID: OffloadMigrationID("not-coupled"), Target: target, TargetCell: "east",
		GeometryVersion: 1, Destination: moving(record.State, 12)}
	if _, err := store.Begin(ctx, source, record, request); !errors.Is(err, ErrStickyOffloadRequired) {
		t.Fatalf("coupled Store accepted reserved offload ID: %v", err)
	}
}
