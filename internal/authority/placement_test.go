package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestActiveSpatialPlacementUsesOneSnapshotWithoutRewritingOldRecords(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	store, source, target := setupTopology(t, kv)
	// X=10 is the half-open seam. Existing storage encodes authority and
	// position, with no separate placement field.
	created := createAt(t, store, target, 10)
	id := created.Authority.Entity
	canonical, present, err := kv.Memory.Get(ctx, store.recordKey(id))
	if err != nil || !present {
		t.Fatalf("canonical bytes = %t %v", present, err)
	}
	for _, key := range []string{"placement", "spatial_placement", "spatial_cell", "ownership_mode"} {
		if bytes.Contains(canonical.Data, []byte(`"`+key+`"`)) {
			t.Fatalf("existing schema gained field %q", key)
		}
	}
	state, err := store.TopologyState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	row, placement, err := store.GetActivePlacement(ctx, id)
	if err != nil || row.Authority != created.Authority || row.Revision != created.Revision ||
		placement != (SpatialPlacement{Cell: "east", GeometryVersion: 1, TopologyRevision: state.Revision}) {
		t.Fatalf("seam placement = row %+v placement %+v error %v", row, placement, err)
	}
	assertReadCounts(t, kv, 1, 0)
	after, _, err := kv.Memory.Get(ctx, store.recordKey(id))
	if err != nil || after.Revision != canonical.Revision || !bytes.Equal(after.Data, canonical.Data) {
		t.Fatal("reading spatial placement rewrote existing canonical bytes")
	}
	if _, err := store.Create(ctx, source, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: 10}}); !errors.Is(err, ErrFenced) {
		t.Fatalf("west owner accepted the east spatial seam: %v", err)
	}
	deleted, err := store.Commit(ctx, target, row, Update{State: row.State, Deleted: true})
	if err != nil {
		t.Fatal(err)
	}
	row, placement, err = store.GetActivePlacement(ctx, id)
	if err != nil || !row.Deleted || row.Revision != deleted.Revision || placement != (SpatialPlacement{}) {
		t.Fatalf("tombstone exposed spatial placement: %+v %+v %v", row, placement, err)
	}
}

func TestDurablePlacementKeepsLegacyReadWithoutClaimingCoherence(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	store, source, _ := setup(t, kv)
	id := createAt(t, store, source, 2).Authority.Entity
	row, placement, err := store.GetActivePlacement(ctx, id)
	if err != nil || row.Authority.Entity != id || placement != (SpatialPlacement{}) {
		t.Fatalf("legacy namespace returned placement evidence: %+v %+v %v", row, placement, err)
	}
	kv.batchError = authoritykv.ErrReadLimit
	if _, _, err := store.GetActivePlacement(ctx, id); !errors.Is(err, ErrPlacementSnapshot) {
		t.Fatalf("point-read fallback presented a coherent placement: %v", err)
	}
	if row, err := store.GetActive(ctx, id); err != nil || row.Authority.Entity != id {
		t.Fatalf("legacy active-record reader changed behavior: %+v %v", row, err)
	}
}

func TestCoherentPlacementTracksOwnerOnlyPublicationWithoutGeometryChange(t *testing.T) {
	ctx := context.Background()
	kv := &failoverGeometryKV{handoffKV: &handoffKV{Memory: authoritykv.NewMemory()}}
	store, source, _ := setupTopology(t, kv)
	spare := testMember("replacement", "west", "spare-boot")
	if err := store.Attach(ctx, spare); err != nil {
		t.Fatal(err)
	}
	kv.leasedReplacement = store.memberKey(spare.Node)
	started := createAt(t, store, source, 2)
	id := started.Authority.Entity
	before, previous, err := store.GetActivePlacement(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	loseGeometryTestMember(t, store, kv, source)
	plan := mesh.TopologyPlan{ID: "same-geometry-owner", ExpectedVersion: 1, Assignments: topologyAssignments(10, spare.Node)}
	if _, err := store.ApplyFailover(ctx, plan, source.Node, memberIdentity(spare)); err != nil {
		t.Fatal(err)
	}
	after, current, err := store.GetActivePlacement(ctx, id)
	if err != nil || current.Cell != previous.Cell || current.GeometryVersion != previous.GeometryVersion ||
		current.TopologyRevision <= previous.TopologyRevision || after.Authority.Node != spare.Node ||
		after.Authority.Epoch != before.Authority.Epoch+1 || after.Fencing == before.Fencing ||
		after.State.Position != before.State.Position {
		t.Fatalf("ownership-only publication conflated position and authority: before=%+v %+v, after=%+v %+v, err=%v",
			before, previous, after, current, err)
	}
	if _, err := store.Commit(ctx, source, before, Update{State: before.State}); !errors.Is(err, ErrFenced) {
		t.Fatalf("old authority used a still-valid geometric Cell to write: %v", err)
	}
}

func TestDurablePlacementKeepsBothCommitPathsFenced(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	store, source, _ := setupTopology(t, kv)
	row := createAt(t, store, source, 2)
	id := row.Authority.Entity
	if _, err := store.Commit(ctx, source, row, Update{State: moving(row.State, 10)}); !errors.Is(err, ErrFenced) {
		t.Fatalf("ordinary commit bypassed coupled placement: %v", err)
	}
	plan := makeAnchoredPlan(row, time.Now().UTC().Add(time.Minute))
	key := commandKey("plan:placement", "anchored placement")
	final, replayed, err := store.CommitAnchoredPlan(ctx, source, "west", key, plan, 2)
	if err != nil || replayed || final.State.Position != row.State.Position || final.Authority != row.Authority {
		t.Fatalf("anchored same-position commit = %+v %t %v", final, replayed, err)
	}

	state, err := store.TopologyState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	admitted, err := json.Marshal(topologyRecord{Topology: state.Topology, Admission: &topologyAdmission{
		ChangeID: "prepared-layout", FrozenCells: []foundation.CellID{"west"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	applied, err := kv.Memory.Transact(ctx, []authoritykv.Check{{Key: store.topologyKey(), Revision: state.Revision}},
		[]authoritykv.Write{{Key: store.topologyKey(), Data: admitted}})
	if err != nil || !applied {
		t.Fatalf("fixture freeze failed: %t %v", applied, err)
	}
	kv.writes = 0
	if _, _, err := store.GetActivePlacement(ctx, id); !errors.Is(err, ErrFrozen) {
		t.Fatalf("frozen layout provided active placement: %v", err)
	}
	if _, err := store.Commit(ctx, source, final, Update{State: final.State, Timers: final.Timers}); !errors.Is(err, ErrFrozen) {
		t.Fatalf("ordinary commit bypassed frozen placement: %v", err)
	}
	plan = makeAnchoredPlan(final, time.Now().UTC().Add(time.Minute))
	if _, _, err := store.CommitAnchoredPlan(ctx, source, "west", commandKey("plan:frozen", "frozen"), plan, 2); !errors.Is(err, ErrFrozen) {
		t.Fatalf("anchored commit bypassed frozen placement: %v", err)
	}
	if kv.writes != 0 {
		t.Fatalf("rejected frozen operations attempted %d transactions", kv.writes)
	}
}

func TestNativeActiveSpatialPlacementProof(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_ETCD")
	if endpoint == "" {
		t.Skip("requires native etcd")
	}
	kv, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	store, err := New(kv, Namespace("test", "native-placement"))
	if err != nil {
		t.Fatal(err)
	}
	westMember := testMember("one", "west", "native-west")
	eastMember := testMember("two", "east", "native-east")
	source, target := memberIdentity(westMember), memberIdentity(eastMember)
	sourceLease, err := kv.GrantLease(ctx, 45)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.AttachLeased(ctx, westMember, sourceLease.ID); err != nil {
		t.Fatal(err)
	}
	if err := store.Attach(ctx, eastMember); err != nil {
		t.Fatal(err)
	}
	if _, err := store.EnsureTopology(ctx, topologyBounds, topologyAssignments(10, source.Node)); err != nil {
		t.Fatal(err)
	}
	row := createAt(t, store, target, 10)
	top, err := store.TopologyState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	captured, proof, err := store.GetActivePlacement(ctx, row.Authority.Entity)
	if err != nil || captured.Revision != row.Revision || proof.Cell != "east" ||
		proof.TopologyRevision != top.Revision || proof.GeometryVersion != top.Topology.EffectiveGeometryVersion() {
		t.Fatalf("native coherent placement = %+v %+v %v", captured, proof, err)
	}
	t.Logf("canonical revision %d and topology revision %d prove spatial Cell %q", captured.Revision, proof.TopologyRevision, proof.Cell)

	started := createAt(t, store, source, 2)
	original, west, err := store.GetActivePlacement(ctx, started.Authority.Entity)
	if err != nil || west.Cell != "west" {
		t.Fatalf("read original west placement: %+v %v", west, err)
	}
	spare := testMember("replacement", "west", "native-spare")
	lease, err := kv.GrantLease(ctx, 45)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.AttachLeased(ctx, spare, lease.ID); err != nil {
		t.Fatal(err)
	}
	if err := store.Detach(ctx, source); err != nil {
		t.Fatal(err)
	}
	plan := mesh.TopologyPlan{ID: "native-owner-only", ExpectedVersion: 1, Assignments: topologyAssignments(10, spare.Node)}
	if _, err := store.ApplyFailover(ctx, plan, source.Node, memberIdentity(spare)); err != nil {
		t.Fatal(err)
	}
	current, placement, err := store.GetActivePlacement(ctx, started.Authority.Entity)
	if err != nil || placement.Cell != west.Cell || placement.GeometryVersion != west.GeometryVersion ||
		placement.TopologyRevision <= west.TopologyRevision || current.Authority.Node != spare.Node ||
		current.Authority.Epoch != original.Authority.Epoch+1 || current.Fencing == original.Fencing {
		t.Fatalf("native owner-only deployment did not retain spatial placement: %+v %+v %v", current, placement, err)
	}
	if _, err := store.Commit(ctx, source, original, Update{State: original.State}); !errors.Is(err, ErrFenced) {
		t.Fatalf("retired owner kept access after native publication: %v", err)
	}
	t.Logf("native owner changed to %s at epoch %d while %s geometry remained %d", current.Authority.Node,
		current.Authority.Epoch, placement.Cell, placement.GeometryVersion)
	t.Run("catalog", func(t *testing.T) {
		exerciseSpatialCatalog(t, store, memberIdentity(spare), target)
	})
}
