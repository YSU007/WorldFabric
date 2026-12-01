package authority

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type rosterStampTestBackend struct {
	*stickyDeltaTestBackend
	loseStampedWrite bool
	lastWrites       []authoritykv.Write
}

func (b *rosterStampTestBackend) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	b.lastWrites = slices.Clone(writes)
	ok, revision, err := b.Memory.TransactRevision(ctx, checks, writes)
	if ok && err == nil && b.loseStampedWrite && slices.ContainsFunc(writes, func(write authoritykv.Write) bool {
		return strings.Contains(write.Key, "/"+workRosterStampStem)
	}) {
		b.loseStampedWrite = false
		return false, 0, authoritykv.ErrResultUnknown
	}
	return ok, revision, err
}

func rosterStampFixture(t *testing.T) (*Store, *WorkIndex, *rosterStampTestBackend, mesh.Identity, mesh.Identity) {
	t.Helper()
	backend := &rosterStampTestBackend{stickyDeltaTestBackend: &stickyDeltaTestBackend{Memory: authoritykv.NewMemory()}}
	store, index, west, east := openRosterStampFixture(t, backend)
	return store, index, backend, west, east
}

func openRosterStampFixture(t *testing.T, backend authoritykv.Store) (*Store, *WorkIndex, mesh.Identity, mesh.Identity) {
	t.Helper()
	ctx := context.Background()
	store, err := OpenStickyMotionPageGuardTopologyV2WideWithRosterStamp(ctx, backend, t.Name(), stickyBoundaryShape(), nil)
	if err != nil {
		t.Fatal(err)
	}
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	west, east := testMember("one", "west", "roster-west"), testMember("two", "east", "roster-east")
	for _, member := range []mesh.Member{west, east} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	return store, index, memberIdentity(west), memberIdentity(east)
}

func assertRosterStamp(t *testing.T, store *Store, node foundation.NodeID, revision int64) {
	t.Helper()
	raw, ok, err := store.motionPages.raw.Get(context.Background(), store.workRosterStampKey(node))
	if err != nil || !ok || raw.Revision != revision || raw.LeaseID != 0 || len(raw.Data) != 1 || raw.Data[0] != 1 {
		t.Fatalf("permanent stamp for %s at revision %d: %+v %v", node, revision, raw, err)
	}
}

func TestWorkRosterStampLifecycleAndGuardReuse(t *testing.T) {
	ctx := context.Background()
	store, index, backend, actor, _ := rosterStampFixture(t)
	mover := createMover(t, store, actor, 2)
	assertRosterStamp(t, store, actor.Node, mover.Revision)
	sample := func(count, attempts, proofs, misses int) (*WorkTickTopology, WorkSnapshot, WorkTickSampleStats) {
		t.Helper()
		rows, topology, stats, err := index.ListForCompactMotionGuardReuseWithRebase(ctx, actor)
		if err != nil || topology == nil || len(rows.Records) != count || stats.MarkerRosterStampAttempts != attempts ||
			stats.MarkerRosterStampProofs != proofs || stats.MarkerRosterStampMisses != misses {
			t.Fatalf("sample rows=%d topology=%t stats=%+v error=%v", len(rows.Records), topology != nil, stats, err)
		}
		return topology, rows, stats
	}
	sample(1, 0, 0, 0)
	delta, full := backend.deltaReads, backend.fullReads
	topology, rows, stats := sample(1, 1, 1, 0)
	if backend.deltaReads != delta || backend.fullReads != full || stats.CompactGuardReuseFullSamples != 1 {
		t.Fatalf("unchanged roster did not skip all prefix reads or retain live guards: %+v", stats)
	}
	_, writer, err := topology.Topology(ctx, true)
	if err != nil || writer == nil {
		t.Fatalf("motion writer: %v", err)
	}
	written, applied, err := writer.TryCommitPageGuarded(ctx, rows.Records, time.Now(), time.Second, nil)
	if err != nil || !applied || len(written) != 1 {
		t.Fatalf("pure guarded motion: rows=%d applied=%t error=%v", len(written), applied, err)
	}
	assertRosterStamp(t, store, actor.Node, mover.Revision)
	_, rows, _ = sample(1, 1, 1, 0)
	if rows.Records[0].State.Position.X != 3 {
		t.Fatalf("old marker roster hid the latest page movement: %+v", rows.Records[0])
	}
	control, err := OpenExistingMotionPageTopology(ctx, backend, t.Name())
	if err != nil {
		t.Fatal(err)
	}
	item, err := control.Create(ctx, actor, entity.Spec{Kind: "city", Position: foundation.Vec2{X: 4}})
	if err != nil {
		t.Fatal(err)
	}
	assertRosterStamp(t, store, actor.Node, item.Revision)
	sample(2, 1, 0, 1)
	timer := Timer{ID: "city-event", At: time.Now().Add(time.Hour),
		Command: entity.Command{Target: item.Authority.Entity, Kind: entity.SetVelocity}}
	updated, err := control.Commit(ctx, actor, item, Update{State: item.State, Timers: []Timer{timer}})
	if err != nil {
		t.Fatal(err)
	}
	assertRosterStamp(t, store, actor.Node, updated.Revision)
	_, rows, _ = sample(2, 1, 0, 1)
	if len(rows.Records[1].Timers) != 1 {
		t.Fatal("marker refresh did not invalidate the stationary cache")
	}
	deleted, err := control.Commit(ctx, actor, updated, Update{State: updated.State, Deleted: true})
	if err != nil {
		t.Fatal(err)
	}
	assertRosterStamp(t, store, actor.Node, deleted.Revision)
	sample(1, 1, 0, 1)
	_, rows, _ = sample(1, 1, 1, 0)
	last := rows.Records[0]
	deleted, err = control.Commit(ctx, actor, last, Update{State: last.State, Deleted: true})
	if err != nil {
		t.Fatal(err)
	}
	assertRosterStamp(t, store, actor.Node, deleted.Revision)
	sample(0, 1, 0, 1)
	sample(0, 1, 1, 0)
}

func TestWorkRosterStampMigrationAndModeFence(t *testing.T) {
	ctx := context.Background()
	store, _, backend, source, target := rosterStampFixture(t)
	if _, err := OpenStickyMotionPageGuardTopologyV2Wide(ctx, backend, t.Name(), stickyBoundaryShape(), nil); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("previous width-specific worker opened stamped world: %v", err)
	}
	if _, err := OpenStickyMotionPageGuardTopologyV2Wide(ctx, backend, "unstamped", stickyBoundaryShape(), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStickyMotionPageGuardTopologyV2WideWithRosterStamp(ctx, backend, "unstamped", stickyBoundaryShape(), nil); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("stamp mode upgraded an established world: %v", err)
	}
	const standbyNamespace = "stamped-standby"
	standbys := []mesh.Standby{{Cell: "west", Node: "spare"}}
	if _, err := OpenStickyMotionPageGuardTopologyV2WideWithRosterStamp(ctx, backend, standbyNamespace, stickyBoundaryShape(), standbys); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStickyMotionPageGuardTopologyV2Wide(ctx, backend, standbyNamespace, stickyBoundaryShape(), standbys); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("previous standby opener opened stamped world: %v", err)
	}
	inspected, err := OpenExistingMotionPageTopology(ctx, backend, standbyNamespace)
	if err != nil || !inspected.stickyMotionRosterStamp || inspected.motionPages.pageWidth != WideMotionPageWidth {
		t.Fatalf("admin standby opener lost the stamped wide mode: %v", err)
	}

	item, err := store.Create(ctx, source, entity.Spec{Kind: "city", Position: foundation.Vec2{X: 4}})
	if err != nil {
		t.Fatal(err)
	}
	id := item.Authority.Entity
	request := Migration{ID: OffloadMigrationID("stamped-migration"), Target: target, TargetCell: "east",
		GeometryVersion: 1, Destination: item.State}
	if _, err := store.Begin(ctx, source, item, request); err != nil {
		t.Fatal(err)
	}
	advance(t, store, source, id, request.ID, Frozen)
	advance(t, store, source, id, request.ID, Transferring)
	advance(t, store, target, id, request.ID, TargetReady)
	advance(t, store, source, id, request.ID, Committing)
	moved := advance(t, store, target, id, request.ID, Committed)
	assertRosterStamp(t, store, source.Node, moved.Revision)
	assertRosterStamp(t, store, target.Node, moved.Revision)
	if _, err := store.Commit(ctx, source, item, Update{State: item.State}); !errors.Is(err, ErrFenced) {
		t.Fatalf("old owner wrote after transfer: %v", err)
	}
	assertRosterStamp(t, store, source.Node, moved.Revision)
}

func TestWorkRosterStampProofRejectsClusterAndRevisionRollback(t *testing.T) {
	for _, clusterChanged := range []bool{false, true} {
		name := "revision"
		if clusterChanged {
			name = "cluster"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			store, index, backend, actor, _ := rosterStampFixture(t)
			createMover(t, store, actor, 4)
			rows, _, _, err := index.ListForStickyMotionMarkerDelta(ctx, actor)
			if err != nil {
				t.Fatal(err)
			}
			previous := index.stickyMarkers.Load()
			delta, full := backend.deltaReads, backend.fullReads
			bad := authoritykv.IdentifiedSnapshot{Revision: rows.Revision - 1, ClusterID: testStickyCluster}
			if clusterChanged {
				bad.Revision, bad.ClusterID = rows.Revision, testStickyCluster+1
			}
			backend.exactOverride = &bad
			_, _, _, err = index.ListForStickyMotionMarkerDelta(ctx, actor)
			if !errors.Is(err, ErrWorkIndexSchema) || errors.Is(err, authoritykv.ErrClusterChanged) != clusterChanged ||
				index.stickyMarkers.Load() != previous || backend.deltaReads != delta || backend.fullReads != full {
				t.Fatalf("rollback was not rejected before fallback: %v", err)
			}
		})
	}
}

func TestWorkRosterStampRawWriteUnknownAndDeduplicated(t *testing.T) {
	ctx := context.Background()
	store, index, backend, actor, _ := rosterStampFixture(t)
	first, err := store.Create(ctx, actor, entity.Spec{Kind: "player",
		Position: foundation.Vec2{X: 2}, Velocity: foundation.Vec2{X: 1},
		Components: map[string]entity.Component{"health": {Public: true, Data: []byte("1")}}})
	if err != nil {
		t.Fatal(err)
	}
	result, topology, _, err := index.ListForCompactMotionBaseHints(ctx, actor)
	if err != nil {
		t.Fatal(err)
	}
	_, writer, err := topology.Topology(ctx, true)
	if err != nil || writer == nil {
		t.Fatalf("motion writer: %v", err)
	}
	var proof MotionVelocityProof
	written, applied, err := writer.TryCommitPageGuarded(ctx, result.Records, time.Now(), time.Second,
		func(_ foundation.EntityID, saved MotionVelocityProof) { proof = saved })
	if err != nil || !applied || len(written) != 1 {
		t.Fatalf("initial move: applied=%t error=%v", applied, err)
	}
	id := first.Authority.Entity
	key := commandKey("stop-with-lost-ack", "stop")
	command := entity.Command{Target: id, Kind: entity.SetVelocity}
	backend.loseStampedWrite = true
	_, err = store.CommitGuardedVelocityFromMotionProof(ctx, actor, "west", key, command,
		entity.PublicUintCondition{Kind: "player", Key: "health", NonZero: true}, proof)
	if !errors.Is(err, authoritykv.ErrResultUnknown) || backend.loseStampedWrite {
		t.Fatalf("proof-backed raw write did not return unknown: %v", err)
	}
	stopped := storedRecord(t, store, id)
	if stopped.State.Velocity != (foundation.Vec2{}) || stopped.State.Version != written[0].State.Version+1 {
		t.Fatalf("unknown write changed incorrect state: %+v", stopped)
	}
	assertRosterStamp(t, store, actor.Node, stopped.Revision)
	if hit, err := store.LookupReceipt(ctx, id, key); !hit || err != nil {
		t.Fatalf("resolved receipt after unknown outcome: %t %v", hit, err)
	}
	fresh, _, stats, err := index.ListForCompactMotionBaseHints(ctx, actor)
	if err != nil || stats.MarkerRosterStampMisses != 1 || len(fresh.Records) != 1 || fresh.Records[0].Revision != stopped.Revision {
		t.Fatalf("miss did not reload the committed stop: %+v %v", stats, err)
	}
	stampKey := store.workRosterStampKey(actor.Node)
	writes := []authoritykv.Write{
		{Key: store.workKey(actor.Node, id), Data: workIndexV1},
		{Key: store.workKey(actor.Node, id+1), Delete: true},
	}
	ok, revision, err := store.transactRevision(ctx, nil, nil, writes)
	if err != nil || !ok || len(backend.lastWrites) != 3 || backend.lastWrites[2].Key != stampKey {
		t.Fatalf("duplicate stamp was not coalesced: %+v %v", backend.lastWrites, err)
	}
	assertRosterStamp(t, store, actor.Node, revision)
	if _, err := store.transact(ctx, nil, []authoritykv.Write{{Key: stampKey, Delete: true}}); !errors.Is(err, ErrWorkIndexSchema) {
		t.Fatalf("reserved stamp deletion passed the write fence: %v", err)
	}
	assertRosterStamp(t, store, actor.Node, revision)
}

func TestWorkRosterStampBackfill(t *testing.T) {
	ctx := context.Background()
	backend := authoritykv.NewMemory()
	store, err := OpenStickyMotionPageGuardTopologyV2WideWithRosterStamp(ctx, backend, t.Name(), stickyBoundaryShape(), nil)
	if err != nil {
		t.Fatal(err)
	}
	member := testMember("one", "west", "before-work-schema")
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	actor := memberIdentity(member)
	mover := createMover(t, store, actor, 3)
	if err := store.Detach(ctx, actor); err != nil {
		t.Fatal(err)
	}
	if _, err := store.EnsureRevisionedWorkIndex(ctx); err != nil {
		t.Fatal(err)
	}
	marker, ok, err := backend.Get(ctx, store.workKey(actor.Node, mover.Authority.Entity))
	if err != nil || !ok || marker.Revision <= mover.Revision {
		t.Fatalf("expected rebuilt marker above original revision: %+v %v", marker, err)
	}
	assertRosterStamp(t, store, actor.Node, marker.Revision)
}

func TestWorkRosterStampCountsAgainstCommitBudgets(t *testing.T) {
	ctx := context.Background()
	store, _, _, actor, _ := rosterStampFixture(t)
	marker := authoritykv.Write{Key: store.workKey(actor.Node, 1), Data: workIndexV1}
	fullOps := []authoritykv.Write{marker}
	for i := 1; i < maxTopologyOperations; i++ {
		fullOps = append(fullOps, authoritykv.Write{Key: store.prefix + "test-budget/" + idPart(foundation.EntityID(i)), Data: []byte{1}})
	}
	key := store.prefix + "test-budget/blob"
	fullBytes := []authoritykv.Write{marker, {Key: key, Data: make([]byte, maxMotionBytes-len(key)-len(marker.Key)-len(marker.Data))}}
	for _, writes := range [][]authoritykv.Write{fullOps, fullBytes} {
		if err := topologyBudget(nil, writes); err != nil {
			t.Fatalf("test payload cannot reach the legacy limit: %v", err)
		}
		if _, err := store.commitTopology(ctx, nil, writes); !errors.Is(err, ErrTopologyLimit) {
			t.Fatalf("topology omitted the stamp from its budget: %v", err)
		}
		writer := &MotionWriter{store: store}
		if _, err := writer.commitCompactTransaction(ctx, nil, writes, nil); !errors.Is(err, ErrMotionLimit) {
			t.Fatalf("motion omitted the stamp from its budget: %v", err)
		}
	}
}
