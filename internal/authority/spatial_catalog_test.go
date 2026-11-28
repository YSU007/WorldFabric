package authority

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestSpatialCatalogCompatibilityAndHandoff(t *testing.T) {
	store, west, east := setupTopology(t, authoritykv.NewMemory())
	exerciseSpatialCatalog(t, store, west, east)
}

// Run the same Store operations against Memory and an etcd namespace.
func exerciseSpatialCatalog(t *testing.T, store *Store, west, east mesh.Identity) {
	t.Helper()
	ctx := context.Background()
	first := createAt(t, store, west, 2)
	second := createAt(t, store, west, 3)
	createAt(t, store, west, 4) // A canonical record can be absent from the catalog.
	firstID, secondID := first.Authority.Entity, second.Authority.Entity

	catalog, err := store.OpenSpatialCatalog()
	if err != nil {
		t.Fatal(err)
	}
	initial, err := catalog.Candidates(ctx, 1, "west", 0, 2)
	if err != nil || len(initial.Candidates) != 0 || initial.More {
		t.Fatalf("legacy rows acquired implicit catalog entries: %+v %v", initial, err)
	}
	raw, present, err := store.kv.Get(ctx, store.recordKey(firstID))
	if err != nil || !present {
		t.Fatalf("read original canonical row: %v %v", present, err)
	}
	for _, id := range []foundation.EntityID{firstID, secondID} {
		if err := catalog.Refresh(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	still, present, err := store.kv.Get(ctx, store.recordKey(firstID))
	if err != nil || !present || still.Revision != raw.Revision || !bytes.Equal(still.Data, raw.Data) {
		t.Fatalf("catalog touched old canonical bytes: original=%+v current=%+v error=%v", raw, still, err)
	}
	page, err := catalog.Candidates(ctx, 1, "west", 0, 2)
	if err != nil || page.More || page.Next != secondID || len(page.Candidates) != 2 ||
		page.Candidates[0].Authority != first.Authority || page.Candidates[1].Authority != second.Authority {
		t.Fatalf("initial bounded candidates: %+v %v", page, err)
	}

	// A writer without a catalog handle makes the first receipt stale.
	current, err := store.Commit(ctx, west, first, Update{State: moving(first.State, 5)})
	if err != nil {
		t.Fatal(err)
	}
	page, err = catalog.Candidates(ctx, 1, "west", 0, 1)
	if err != nil || !page.More || page.Next != firstID || len(page.Candidates) != 0 {
		t.Fatalf("stale receipt did not advance the cursor: %+v %v", page, err)
	}
	page, err = catalog.Candidates(ctx, 1, "west", page.Next, 1)
	if err != nil || page.More || page.Next != secondID || len(page.Candidates) != 1 ||
		page.Candidates[0].RecordRevision != second.Revision {
		t.Fatalf("valid receipt after stale page: %+v %v", page, err)
	}

	// Run the existing handoff protocol through the half-open seam.
	handoff := Migration{ID: "catalog-handoff", Target: east, TargetCell: "east", GeometryVersion: 1,
		Destination: moving(current.State, 10)}
	if _, err := store.Begin(ctx, west, current, handoff); err != nil {
		t.Fatal(err)
	}
	for _, step := range []Stage{Frozen, Transferring, TargetReady, Committing, Committed, Forwarding} {
		actor := west
		if step == TargetReady || step == Forwarding {
			actor = east
		}
		current = advance(t, store, actor, firstID, handoff.ID, step)
	}
	if err := catalog.Refresh(ctx, firstID); err != nil {
		t.Fatal(err)
	}
	assertCatalogKeyAbsent(t, store, catalog.entryKey(1, "west", firstID))
	page, err = catalog.Candidates(ctx, 1, "east", 0, 2)
	if err != nil || len(page.Candidates) != 1 || page.Candidates[0].Authority != current.Authority ||
		page.Candidates[0].Placement.Cell != "east" || page.Candidates[0].RecordRevision != current.Revision ||
		current.Authority.Epoch != first.Authority.Epoch+1 {
		t.Fatalf("east candidate after handoff: %+v %v", page, err)
	}
	if _, err := store.Commit(ctx, east, current, Update{State: current.State, Deleted: true}); err != nil {
		t.Fatal(err)
	}
	page, err = catalog.Candidates(ctx, 1, "east", 0, 1)
	if err != nil || len(page.Candidates) != 0 || page.Next != firstID {
		t.Fatalf("tombstone leaked a candidate: %+v %v", page, err)
	}
	if err := catalog.Refresh(ctx, firstID); err != nil {
		t.Fatal(err)
	}
	assertCatalogKeyAbsent(t, store, catalog.entryKey(1, "east", firstID))
	assertCatalogKeyAbsent(t, store, catalog.reverseKey(firstID))
}

func TestSpatialCatalogFencesConfirmedAndUnknownRefreshes(t *testing.T) {
	ctx := context.Background()
	backend := &catalogFaultKV{Memory: authoritykv.NewMemory()}
	store, west, _ := setupTopology(t, backend)
	row := createAt(t, store, west, 2)
	id := row.Authority.Entity
	catalog, err := store.OpenSpatialCatalog()
	if err != nil {
		t.Fatal(err)
	}
	backend.beforeWrite = func() {
		row, err = store.Commit(ctx, west, row, Update{State: moving(row.State, 3)})
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := catalog.Refresh(ctx, id); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale canonical snapshot refresh: %v", err)
	}
	assertCatalogKeyAbsent(t, store, catalog.entryKey(1, "west", id))
	assertCatalogKeyAbsent(t, store, catalog.reverseKey(id))
	backend.loseReply = true
	if err := catalog.Refresh(ctx, id); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("lost refresh acknowledgement: %v", err)
	}
	reverse, present, err := backend.Get(ctx, catalog.reverseKey(id))
	if err != nil || !present {
		t.Fatalf("lost acknowledgement did not persist receipt: %v %v", present, err)
	}
	if err := catalog.Refresh(ctx, id); err != nil {
		t.Fatal(err)
	}
	repeated, _, err := backend.Get(ctx, catalog.reverseKey(id))
	if err != nil || repeated.Revision != reverse.Revision {
		t.Fatalf("retry rewrote equivalent catalog proof: %+v %v", repeated, err)
	}
	backend.beforeRead = func() {
		row, err = store.Commit(ctx, west, row, Update{State: moving(row.State, 4)})
		if err != nil {
			t.Fatal(err)
		}
	}
	page, err := catalog.Candidates(ctx, 1, "west", 0, 1)
	if err != nil || len(page.Candidates) != 0 || page.Next != id {
		t.Fatalf("older scanned marker survived exact validation: %+v %v", page, err)
	}
}

func TestSpatialCatalogRejectsStaleGeometryAndResolvesSeamIndependently(t *testing.T) {
	ctx := context.Background()
	backend := &catalogFaultKV{Memory: authoritykv.NewMemory()}
	store, west, _ := setupTopology(t, backend)
	row := createAt(t, store, west, 8)
	id := row.Authority.Entity
	catalog, err := store.OpenSpatialCatalog()
	if err != nil {
		t.Fatal(err)
	}
	live, err := store.topologyAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	point, err := live.resolveSpatialPoint(foundation.Vec2{X: 10})
	if _, assigned := live.authorityAssignment(row.Authority.Node, row.Authority.Cell); err != nil || !assigned ||
		point.Cell != "east" || row.Authority.Cell != "west" {
		t.Fatalf("position depends on authority assignment: %+v %+v %v", row.Authority, point, err)
	}
	if _, err := store.Commit(ctx, west, row, Update{State: moving(row.State, 10)}); !errors.Is(err, ErrFenced) {
		t.Fatalf("catalog opened sticky ownership implicitly: %v", err)
	}
	if err := catalog.Refresh(ctx, id); err != nil {
		t.Fatal(err)
	}
	backend.beforeRead = func() {
		plan := mesh.TopologyPlan{ID: "catalog-geometry", ExpectedVersion: 1, Assignments: topologyAssignments(6, west.Node)}
		if _, err := store.ApplyTopology(ctx, plan); err != nil {
			t.Fatal(err)
		}
	}
	if page, err := catalog.Candidates(ctx, 1, "west", 0, 1); !errors.Is(err, ErrConflict) || len(page.Candidates) != 0 {
		t.Fatalf("obsolete geometry produced candidates: %+v %v", page, err)
	}
	if err := catalog.Refresh(ctx, id); err != nil {
		t.Fatal(err)
	}
	assertCatalogKeyAbsent(t, store, catalog.entryKey(1, "west", id))
	page, err := catalog.Candidates(ctx, 2, "east", 0, 1)
	if err != nil || len(page.Candidates) != 1 || page.Candidates[0].Placement.GeometryVersion != 2 ||
		page.Candidates[0].Authority.Cell != "east" {
		t.Fatalf("new geometry proof: %+v %v", page, err)
	}
	if _, err := catalog.Candidates(ctx, 2, "east", 0, MaxSpatialCatalogPage+1); !errors.Is(err, authoritykv.ErrInvalid) {
		t.Fatalf("over-budget catalog page accepted: %v", err)
	}
}

func TestSpatialCatalogRefreshComparesTopologyAndReverseReceipt(t *testing.T) {
	ctx := context.Background()
	backend := &catalogFaultKV{Memory: authoritykv.NewMemory()}
	store, west, _ := setupTopology(t, backend)
	// Leave the row untouched so only the topology and receipt checks can
	// reject the pending refreshes.
	row := createAt(t, store, west, 2)
	id := row.Authority.Entity
	catalog, err := store.OpenSpatialCatalog()
	if err != nil {
		t.Fatal(err)
	}
	backend.beforeWrite = func() {
		plan := mesh.TopologyPlan{ID: "catalog-refresh-geometry", ExpectedVersion: 1, Assignments: topologyAssignments(6, west.Node)}
		if _, err := store.ApplyTopology(ctx, plan); err != nil {
			t.Fatal(err)
		}
	}
	if err := catalog.Refresh(ctx, id); !errors.Is(err, ErrConflict) {
		t.Fatalf("refresh published old geometry: %v", err)
	}
	if got := storedRecord(t, store, id); got.Revision != row.Revision {
		t.Fatalf("test geometry unexpectedly rewrote the canonical row: %+v", got)
	}
	assertCatalogKeyAbsent(t, store, catalog.entryKey(1, "west", id))
	assertCatalogKeyAbsent(t, store, catalog.reverseKey(id))
	backend.beforeWrite = func() {
		if err := catalog.Refresh(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	if err := catalog.Refresh(ctx, id); !errors.Is(err, ErrConflict) {
		t.Fatalf("refresh publishing the same stale reverse check succeeded: %v", err)
	}
	entryKey := catalog.entryKey(2, "west", id)
	if ok, err := backend.Memory.Transact(ctx, nil, []authoritykv.Write{{Key: entryKey, Delete: true}}); !ok || err != nil {
		t.Fatalf("fixture could not remove forward key: %t %v", ok, err)
	}
	if err := catalog.Refresh(ctx, id); !errors.Is(err, ErrConflict) {
		t.Fatalf("refresh accepted missing key with a live reverse receipt: %v", err)
	}
}

func assertCatalogKeyAbsent(t *testing.T, store *Store, key string) {
	t.Helper()
	if value, found, err := store.kv.Get(context.Background(), key); err != nil || found {
		t.Fatalf("expected no catalog key %q, got %+v %v", key, value, err)
	}
}

type catalogFaultKV struct {
	*authoritykv.Memory
	beforeRead  func()
	beforeWrite func()
	loseReply   bool
}

func (k *catalogFaultKV) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	if before := k.beforeRead; before != nil {
		k.beforeRead = nil
		before()
	}
	return k.Memory.GetMany(ctx, keys)
}

func (k *catalogFaultKV) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	if before := k.beforeWrite; before != nil {
		k.beforeWrite = nil
		before()
	}
	ok, err := k.Memory.Transact(ctx, checks, writes)
	if ok && k.loseReply {
		k.loseReply = false
		return false, authoritykv.ErrResultUnknown
	}
	return ok, err
}
