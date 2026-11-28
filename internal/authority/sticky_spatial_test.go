package authority

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func indexedSpatialFixture(t *testing.T, kv authoritykv.Store) (*Store, string, mesh.Topology, mesh.Identity, mesh.Identity) {
	t.Helper()
	nonce, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	shape := mesh.Topology{Bounds: topologyBounds, Assignments: topologyAssignments(10, "one")}
	namespace := "indexed-spatial-" + nonce
	store, err := OpenIndexedStickyTopology(ctx, kv, namespace, shape)
	if err != nil {
		t.Fatal(err)
	}
	west, east := testMember("one", "west", "first"), testMember("two", "east", "first")
	for _, member := range []mesh.Member{west, east} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	return store, namespace, shape, memberIdentity(west), memberIdentity(east)
}

func assertIndexedMembers(t *testing.T, s *Store, cell foundation.CellID, node foundation.NodeID, want ...foundation.EntityID) int64 {
	t.Helper()
	rows, err := s.ReadSpatialMembership(context.Background(), cell, node, 128)
	if err != nil || rows.Revision <= 0 || len(rows.Entities) != len(want) ||
		(len(want) != 0 && !reflect.DeepEqual(rows.Entities, want)) {
		t.Fatalf("members %s/%s = %+v, %v; want %v", cell, node, rows, err, want)
	}
	return rows.Revision
}

func indexedMembershipRowRevision(t *testing.T, s *Store, cell foundation.CellID, node foundation.NodeID, entity foundation.EntityID) int64 {
	t.Helper()
	row, found, err := s.kv.Get(context.Background(), s.spatialMembershipPrefix(cell, node)+idPart(entity))
	if err != nil || !found {
		t.Fatalf("required membership row: found=%t err=%v", found, err)
	}
	return row.Revision
}

func TestIndexedStickySpatialLifecycle(t *testing.T) {
	testIndexedStickySpatialLifecycle(t, authoritykv.NewMemory())
}

func TestNativeIndexedStickySpatialLifecycle(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_ETCD")
	if endpoint == "" {
		t.Skip("requires native etcd")
	}
	kv, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	testIndexedStickySpatialLifecycle(t, kv)
}

func testIndexedStickySpatialLifecycle(t *testing.T, kv authoritykv.Store) {
	t.Helper()
	ctx := context.Background()
	s, _, _, west, east := indexedSpatialFixture(t, kv)
	initial := createAt(t, s, west, 8)
	id := initial.Authority.Entity
	keyedSpec := entity.Spec{Kind: "keyed", Position: foundation.Vec2{X: 12}}
	keyed, replay, err := s.CreateKeyed(ctx, east, SpawnKey{Scope: "indexed", ID: "create"}, keyedSpec)
	if err != nil || replay {
		t.Fatalf("keyed create: replay=%t err=%v", replay, err)
	}
	grant, pending := createTestJoin(t, s, west, 2)
	assertIndexedMembers(t, s, "west", west.Node, id, pending.Authority.Entity)
	assertIndexedMembers(t, s, "east", east.Node, keyed.Authority.Entity)
	if revision := indexedMembershipRowRevision(t, s, "west", west.Node, id); revision != initial.Revision {
		t.Fatalf("canonical and membership create revisions differ: %d vs %d", initial.Revision, revision)
	}
	if rows, err := s.ReadSpatialMembership(ctx, "west", west.Node, 1); !errors.Is(err, authoritykv.ErrReadLimit) ||
		rows.Revision != 0 || rows.Entities != nil {
		t.Fatalf("limited range returned partial evidence: %+v %v", rows, err)
	}
	if audit, err := s.AuditSpatialMembership(ctx, 1); !errors.Is(err, authoritykv.ErrReadLimit) || audit != (SpatialMembershipAudit{}) {
		t.Fatalf("limited audit returned partial evidence: %+v %v", audit, err)
	}
	next, err := s.Commit(ctx, west, initial, Update{State: moving(initial.State, 9)})
	if err != nil || indexedMembershipRowRevision(t, s, "west", west.Node, id) != initial.Revision {
		t.Fatalf("same-cell movement refreshed membership: %v", err)
	}
	next, err = s.Commit(ctx, west, next, Update{State: moving(next.State, 10)})
	if err != nil || next.Authority != initial.Authority || indexedMembershipRowRevision(t, s, "east", west.Node, id) != next.Revision {
		t.Fatalf("canonical movement did not move physical membership atomically: %+v %v", next, err)
	}
	assertIndexedMembers(t, s, "west", west.Node, pending.Authority.Entity)
	assertIndexedMembers(t, s, "east", west.Node, id)
	eastMembership := next.Revision

	condition := sourceCondition(t, s, keyed, next)
	next, replay, err = s.CommitConditioned(ctx, west, next, "indexed-condition", condition)
	if err != nil || replay || indexedMembershipRowRevision(t, s, "east", west.Node, id) != eastMembership {
		t.Fatalf("conditioned component write changed membership: replay=%t err=%v", replay, err)
	}
	plan := makeAnchoredPlan(next, time.Unix(3000, 0))
	next, replay, err = s.CommitAnchoredPlan(ctx, west, "west", commandKey("indexed-plan", "exact"), plan, 4)
	if err != nil || replay || indexedMembershipRowRevision(t, s, "east", west.Node, id) != eastMembership {
		t.Fatalf("anchored plan changed membership: replay=%t err=%v", replay, err)
	}
	expiry := commandKey("fire-plan:_system/join:expire", "despawn")
	expired, err := s.Commit(ctx, west, pending, Update{State: pending.State, Deleted: true, Key: &expiry, Effect: &pending.Timers[0].Command})
	if err != nil || !expired.Deleted {
		t.Fatalf("pending Join expiry did not delete canonical entity: %+v %v", expired, err)
	}
	replayed, found, err := s.LookupJoinGrant(ctx, joinTestKey)
	if err != nil || !found || replayed.State != JoinExpired || replayed.Entity != grant.Entity {
		t.Fatalf("pending Join expiry receipt: %+v found=%t err=%v", replayed, found, err)
	}
	assertIndexedMembers(t, s, "west", west.Node)

	next, err = s.Commit(ctx, west, next, Update{State: moving(next.State, 4), Timers: next.Timers})
	if err != nil {
		t.Fatal(err)
	}
	position, timers := next.State.Position, next.Timers
	westMembership := next.Revision
	move := Migration{ID: OffloadMigrationID("indexed-offload"), Target: east, TargetCell: "east", GeometryVersion: 1, Destination: next.State}
	next, err = s.Begin(ctx, west, next, move)
	if err != nil {
		t.Fatal(err)
	}
	for _, transition := range []struct {
		actor mesh.Identity
		stage Stage
	}{{west, Frozen}, {west, Transferring}, {east, TargetReady}, {west, Committing}} {
		next, err = s.AdvanceFrom(ctx, transition.actor, next, transition.stage)
		if err != nil || indexedMembershipRowRevision(t, s, "west", west.Node, id) != westMembership {
			t.Fatalf("migration stage %s refreshed membership: %v", transition.stage, err)
		}
	}
	if _, err := s.AdvanceBatch(ctx, west, west, east, []HandoffRef{{Entity: id, ID: move.ID}}, Committed); !errors.Is(err, ErrStickyFixedLayout) {
		t.Fatalf("unplanned batch writer did not fail closed: %v", err)
	}
	if uncommitted := storedRecord(t, s, id); uncommitted.Revision != next.Revision || uncommitted.Migration.Stage != Committing {
		t.Fatalf("unsupported writer changed the canonical row: %+v", uncommitted)
	}
	next, err = s.AdvanceFrom(ctx, west, next, Committed)
	if err != nil || next.Authority.Node != east.Node || next.State.Position != position || !reflect.DeepEqual(next.Timers, timers) ||
		indexedMembershipRowRevision(t, s, "west", east.Node, id) != next.Revision {
		t.Fatalf("offload must move supplier only: record=%+v err=%v", next, err)
	}
	assertIndexedMembers(t, s, "west", west.Node)
	assertIndexedMembers(t, s, "west", east.Node, id)
	membershipRevision := next.Revision
	eastRestart := testMember("two", "east", "second")
	if err := s.Attach(ctx, eastRestart); err != nil {
		t.Fatal(err)
	}
	recovered, err := s.Recover(ctx, memberIdentity(eastRestart), id)
	if err != nil || recovered.Authority.Epoch != next.Authority.Epoch+1 || recovered.Fencing == next.Fencing ||
		indexedMembershipRowRevision(t, s, "west", east.Node, id) != membershipRevision {
		t.Fatalf("same-node recovery refreshed membership: %+v %v", recovered, err)
	}
	if _, err := s.Commit(ctx, east, next, Update{State: moving(next.State, 11)}); !errors.Is(err, ErrFenced) {
		t.Fatalf("retired owner wrote through the index: %v", err)
	}
	if _, err := s.Commit(ctx, memberIdentity(eastRestart), recovered, Update{State: recovered.State, Deleted: true}); err != nil {
		t.Fatal(err)
	}
	assertIndexedMembers(t, s, "west", east.Node)
	if audit, err := s.AuditSpatialMembership(ctx, 4); err != nil || audit.Live != 1 || audit.Members != 1 {
		t.Fatalf("final coherent snapshot = %+v %v", audit, err)
	}
}

func TestIndexedStickySpatialMotionCountsDirectoryWritesInBatchBudget(t *testing.T) {
	ctx := context.Background()
	s, _, _, west, _ := indexedSpatialFixture(t, authoritykv.NewMemory())
	// Each mover crosses the seam and needs three success operations: the
	// canonical put, previous membership delete and next membership put.
	const fitting = maxMotionOperationsPerList / 3
	for range fitting + 1 {
		createMover(t, s, west, 9)
	}
	writer, rows := motionRows(t, s, west)
	if len(rows) != fitting+1 {
		t.Fatalf("unexpected motion input count %d", len(rows))
	}
	start, err := s.ReadSpatialMembership(ctx, "west", west.Node, fitting+1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Commit(ctx, rows, time.Unix(3000, 0), time.Second); !errors.Is(err, ErrMotionLimit) {
		t.Fatalf("oversized batch was not rejected: %v", err)
	}
	unchanged, err := s.ReadSpatialMembership(ctx, "west", west.Node, fitting+1)
	if err != nil || !reflect.DeepEqual(start, unchanged) {
		t.Fatalf("oversized batch changed directory or revision: %+v %v", unchanged, err)
	}
	written, err := writer.Commit(ctx, rows[:fitting], time.Unix(3000, 0), time.Second)
	if err != nil || len(written) != fitting {
		t.Fatalf("bounded motion batch: written=%d err=%v", len(written), err)
	}
	for _, record := range written {
		if revision := indexedMembershipRowRevision(t, s, "east", west.Node, record.Authority.Entity); revision != record.Revision {
			t.Fatalf("record %d and its new membership differ in revision", record.Authority.Entity)
		}
	}
	assertIndexedMembers(t, s, "west", west.Node, rows[fitting].Authority.Entity)
	if _, err := writer.Commit(ctx, rows[:fitting], time.Unix(3000, 0), time.Second); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale motion CAS was allowed: %v", err)
	}
	if audit, err := s.AuditSpatialMembership(ctx, fitting+1); err != nil || audit.Live != fitting+1 || audit.Members != fitting+1 {
		t.Fatalf("coherent motion snapshot = %+v %v", audit, err)
	}
}

func TestIndexedStickySpatialModeAndCorruption(t *testing.T) {
	ctx := context.Background()
	kv := authoritykv.NewMemory()
	s, namespace, shape, west, _ := indexedSpatialFixture(t, kv)
	if _, err := OpenStickyTopology(ctx, kv, namespace, shape); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("legacy sticky writer was admitted: %v", err)
	}
	reopened, err := OpenIndexedStickyTopology(ctx, kv, namespace, shape)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStickyTopology(ctx, kv, "ordinary-sticky", shape); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenIndexedStickyTopology(ctx, kv, "ordinary-sticky", shape); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("existing sticky world silently upgraded: %v", err)
	}
	row, found, err := kv.Get(ctx, s.topologyKey())
	var legacy struct {
		Version uint64
		Sticky  json.RawMessage `json:"sticky_topology"`
	}
	if err != nil || !found || json.Unmarshal(row.Data, &legacy) != nil || legacy.Version != 0 || legacy.Sticky != nil {
		t.Fatalf("stored indexed topology exposed legacy admission data: %+v %v", legacy, err)
	}
	record := createAt(t, s, west, 3)
	assertIndexedMembers(t, reopened, "west", west.Node, record.Authority.Entity)
	oldWriter, err := New(kv, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := oldWriter.Commit(ctx, west, record, Update{State: moving(record.State, 11)}); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("unbound writer changed canonical state: %v", err)
	}
	key := s.spatialMembershipPrefix("west", west.Node) + idPart(record.Authority.Entity)
	canonical, found, err := kv.Get(ctx, s.recordKey(record.Authority.Entity))
	if err != nil || !found {
		t.Fatalf("canonical fixture: %t %v", found, err)
	}
	checks := []authoritykv.Check{s.recordCheck(record), {Key: s.topologyKey(), Revision: row.Revision}}
	if ok, err := s.transact(ctx, checks, []authoritykv.Write{{Key: canonical.Key, Data: canonical.Data}}); ok || !errors.Is(err, ErrSpatialMembership) {
		t.Fatalf("unplanned raw canonical writer bypassed coverage guard: %t %v", ok, err)
	}
	corrupt := func(write authoritykv.Write) {
		t.Helper()
		if ok, err := kv.Transact(ctx, nil, []authoritykv.Write{write}); err != nil || !ok {
			t.Fatalf("tamper fixture: %t %v", ok, err)
		}
		if audit, err := s.AuditSpatialMembership(ctx, 8); !errors.Is(err, ErrSpatialMembership) || audit != (SpatialMembershipAudit{}) {
			t.Fatalf("inconsistent snapshot accepted: %+v %v", audit, err)
		}
	}
	corrupt(authoritykv.Write{Key: key, Data: []byte("wrong evidence")})
	if got, err := s.ReadSpatialMembership(ctx, "west", west.Node, 8); !errors.Is(err, ErrSpatialMembership) || got.Revision != 0 {
		t.Fatalf("invalid scoped membership accepted: %+v %v", got, err)
	}
	corrupt(authoritykv.Write{Key: key, Delete: true})
	corrupt(authoritykv.Write{Key: s.spatialMembershipPrefix("east", west.Node) + idPart(record.Authority.Entity), Data: []byte(spatialMembershipValue)})
	if ok, err := kv.Transact(ctx, nil, []authoritykv.Write{{Key: s.topologyKey(), Data: row.Data}}); err != nil || !ok {
		t.Fatalf("move topology revision fixture: %t %v", ok, err)
	}
	if _, err := s.Commit(ctx, west, record, Update{State: moving(record.State, 11)}); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("indexed writer accepted a different baseline topology revision: %v", err)
	}
}

func TestIndexedStickySpatialWritesUseCanonicalReadsAndResolveLostReply(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, _, _, west, _ := indexedSpatialFixture(t, kv)
	first := createMover(t, s, west, 8)
	operation := commandKey("lost-move", "move first")
	change := Update{State: moving(first.State, 10), Key: &operation}
	reset := func() { kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0 }
	reset()
	kv.after = func(ok bool, revision int64, err error) (bool, int64, error) {
		if err != nil || !ok || revision <= first.Revision {
			t.Fatalf("lost-reply fixture never committed: %t %d %v", ok, revision, err)
		}
		return false, 0, authoritykv.ErrResultUnknown
	}
	if _, err := s.Commit(ctx, west, first, change); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("unknown result was discarded: %v", err)
	}
	// Same canonical scoped read and CAS as the nonindexed write path.
	assertReadCounts(t, kv, 1, 1)
	if rows, err := s.ReadSpatialMembership(ctx, "west", west.Node, 1); err != nil || len(rows.Entities) != 0 {
		t.Fatalf("old key after lost reply: %+v %v", rows, err)
	}
	assertIndexedMembers(t, s, "east", west.Node, first.Authority.Entity)
	assertReadCounts(t, kv, 1, 1)
	reset()
	observed, err := s.Commit(ctx, west, first, change)
	if err != nil || observed.State.Position != change.State.Position {
		t.Fatalf("receipt replay could not resolve unknown movement: %+v %v", observed, err)
	}
	assertReadCounts(t, kv, 1, 0)
	if revision := indexedMembershipRowRevision(t, s, "east", west.Node, first.Authority.Entity); revision != observed.Revision {
		t.Fatalf("replay refreshed the index: membership revision %d, canonical revision %d", revision, observed.Revision)
	}
	writer, records := motionRows(t, s, west)
	reset()
	if wrote, err := writer.Commit(ctx, records, time.Unix(3000, 0), time.Second); err != nil || len(wrote) != 1 {
		t.Fatalf("motion with unchanged membership: %v %v", wrote, err)
	}
	assertReadCounts(t, kv, 0, 1)
}

func TestIndexedStickySpatialMotionReservesPlacementCompare(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, _, _, west, _ := indexedSpatialFixture(t, kv)
	for range MaxMotionBatch {
		createMover(t, s, west, 2)
	}
	writer, records := motionRows(t, s, west)
	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	if _, err := writer.Commit(ctx, records, time.Unix(3000, 0), time.Second); !errors.Is(err, ErrMotionLimit) {
		t.Fatalf("expected local comparison limit including permanent admission: %v", err)
	}
	assertReadCounts(t, kv, 0, 0)
	records = records[:len(records)-1]
	written, err := writer.Commit(ctx, records, time.Unix(3000, 0), time.Second)
	if err != nil || len(written) != len(records) {
		t.Fatalf("expected maximum within-cell indexed cohort: written=%d err=%v", len(written), err)
	}
	assertReadCounts(t, kv, 0, 1)
}
