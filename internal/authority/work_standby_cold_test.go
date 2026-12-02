package authority

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type standbyColdTestKV struct {
	*leasedStandbyTestKV
	basePrefix string
	gate       *standbyColdReadGate
}

type standbyColdReadGate struct {
	entered chan struct{}
	release chan struct{}
	active  atomic.Int32
}

func (b *standbyColdTestKV) ListIdentifiedPrefix(ctx context.Context, prefix string, _ int) (authoritykv.IdentifiedSnapshot, error) {
	rows, revision, err := b.Memory.ListRevision(ctx, prefix)
	return authoritykv.IdentifiedSnapshot{Values: rows, Revision: revision, ClusterID: testStickyCluster}, err
}

func (b *standbyColdTestKV) ListPrefixChanges(ctx context.Context, prefix string, after int64, limit int, keys []string) (authoritykv.PrefixChangesSnapshot, error) {
	snapshot, err := b.Memory.ListPrefixChanges(ctx, prefix, after, limit, keys)
	snapshot.ClusterID = testStickyCluster
	return snapshot, err
}

func (b *standbyColdTestKV) GetManyWithIdentity(ctx context.Context, keys []string) (authoritykv.IdentifiedSnapshot, error) {
	if b.gate != nil && len(keys) != 0 && strings.HasPrefix(keys[0], b.basePrefix) {
		b.gate.active.Add(1)
		defer b.gate.active.Add(-1)
		select {
		case b.gate.entered <- struct{}{}:
		default:
		}
		select {
		case <-b.gate.release:
		case <-ctx.Done():
			return authoritykv.IdentifiedSnapshot{}, ctx.Err()
		}
	}
	rows, err := b.Memory.GetMany(ctx, keys)
	if err != nil {
		return authoritykv.IdentifiedSnapshot{}, err
	}
	for i := range rows {
		if b.keys[rows[i].Key] {
			rows[i].LeaseID = 1
		}
	}
	_, revision, err := b.Memory.ListRevision(ctx, "unused")
	return authoritykv.IdentifiedSnapshot{Values: rows, Revision: revision, ClusterID: testStickyCluster}, err
}

func (b *standbyColdTestKV) GetManyWithRevisionHints(ctx context.Context, hints []authoritykv.ExactRevisionHint) (authoritykv.RevisionExactSnapshot, error) {
	keys, revisions := make([]string, len(hints)), make(map[string]int64, len(hints))
	for i, hint := range hints {
		keys[i], revisions[hint.Key] = hint.Key, hint.Revision
	}
	snapshot, err := b.GetManyWithIdentity(ctx, keys)
	if err != nil {
		return authoritykv.RevisionExactSnapshot{}, err
	}
	proof := authoritykv.RevisionExactSnapshot{Revision: snapshot.Revision, ClusterID: snapshot.ClusterID, UsedHints: true}
	for _, row := range snapshot.Values {
		if revisions[row.Key] == row.Revision {
			proof.Unchanged = append(proof.Unchanged, authoritykv.Check{Key: row.Key, Revision: row.Revision})
		} else {
			proof.Rows = append(proof.Rows, row)
		}
	}
	return proof, nil
}

func TestStandbyColdMotionInventory(t *testing.T) {
	const (
		parallelism = 3
		movers      = 360
		stationary  = 240
	)
	ctx, fail := context.WithTimeout(context.Background(), 12*time.Second)
	defer fail()
	backend := &standbyColdTestKV{leasedStandbyTestKV: &leasedStandbyTestKV{
		handoffKV: &handoffKV{Memory: authoritykv.NewMemory()}, keys: make(map[string]bool),
	}}
	source, candidate := testMember("one", "west", "initial"), testMember("spare", "west", "successor")
	store, err := OpenStickyMotionPageGuardTopologyV2WideWithRosterStamp(ctx, backend, t.Name(), stickyBoundaryShape(),
		[]mesh.Standby{{Node: candidate.Node, Cell: candidate.Cell}})
	if err != nil {
		t.Fatal(err)
	}
	openIndex := func() *WorkIndex {
		t.Helper()
		index, err := store.EnsureRevisionedWorkIndex(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return index
	}
	regular, accelerated := openIndex(), openIndex()
	for _, member := range []mesh.Member{source, candidate} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	former, actor := memberIdentity(source), memberIdentity(candidate)
	for range movers {
		createMover(t, store, former, 2)
	}
	for range stationary {
		createAt(t, store, former, 3)
	}
	if err := store.Detach(ctx, former); err != nil {
		t.Fatal(err)
	}
	backend.keys[store.memberKey(candidate.Node)] = true
	if ok, err := backend.Memory.Transact(ctx, nil, []authoritykv.Write{{
		Key: store.leasedMemberKey(former.Node), Data: []byte(former.Incarnation),
	}}); !ok || err != nil {
		t.Fatalf("source lease evidence: %t %v", ok, err)
	}
	plan := mesh.TopologyPlan{ID: "first-promotion", ExpectedVersion: 1, Assignments: topologyAssignments(10, actor.Node)}
	live, err := store.ApplyFailover(ctx, plan, former.Node, actor)
	if err != nil || live.Version != 2 {
		t.Fatalf("promote: %+v %v", live, err)
	}
	want, top, wantStats, err := regular.ListForCompactMotionGuardReuseWithRebase(ctx, actor)
	if err != nil || len(want.Indexed) != movers+stationary || len(want.Records) != movers+stationary {
		t.Fatalf("baseline sample has %d markers, %d records: %v", len(want.Indexed), len(want.Records), err)
	}
	wantTopology, _, err := top.Topology(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	backend.basePrefix = store.motionPages.physicalRecordKey(store.motionPages.recordPrefix)
	type result struct {
		snapshot WorkSnapshot
		topology *WorkTickTopology
		stats    WorkTickSampleStats
		err      error
	}
	start := func(ctx context.Context, index *WorkIndex) (*standbyColdReadGate, <-chan result) {
		gate := &standbyColdReadGate{entered: make(chan struct{}, parallelism), release: make(chan struct{})}
		backend.gate = gate
		done := make(chan result, 1)
		go func() {
			rows, topology, stats, err := index.ListForStandbyColdMotionTick(ctx, actor, parallelism)
			done <- result{rows, topology, stats, err}
		}()
		return gate, done
	}
	awaitParallel := func(gate *standbyColdReadGate) {
		t.Helper()
		for range parallelism {
			select {
			case <-gate.entered:
			case <-ctx.Done():
				t.Fatal("a full wave of independent exact requests did not overlap")
			}
		}
		if active := gate.active.Load(); active != parallelism {
			t.Fatalf("expected %d concurrent physical reads, got %d", parallelism, active)
		}
	}

	gate, done := start(ctx, accelerated)
	awaitParallel(gate)
	if accelerated.cached.Load() != nil || accelerated.stickyMarkers.Load() != nil {
		t.Fatal("an unfinished cold wave published cache state")
	}
	close(gate.release)
	got := <-done
	backend.gate = nil
	if got.err != nil || !reflect.DeepEqual(got.snapshot, want) {
		t.Fatalf("parallel snapshot differs from the serial inventory: revision=%d indexed=%d records=%d stats=%+v error=%v",
			got.snapshot.Revision, len(got.snapshot.Indexed), len(got.snapshot.Records), got.stats, got.err)
	}
	gotCache, wantCache := accelerated.cached.Load(), regular.cached.Load()
	if got.stats.StandbyColdParallelBatches < parallelism || got.stats.CanonicalRequests != wantStats.CanonicalRequests ||
		got.stats.CanonicalRequestedKeys != wantStats.CanonicalRequestedKeys ||
		!reflect.DeepEqual(gotCache.compactGuardBases, wantCache.compactGuardBases) {
		t.Fatalf("batch envelope or retained guard proofs differ: parallel=%+v serial=%+v", got.stats, wantStats)
	}
	if gotCache.compactBases == nil || len(gotCache.compactBases.rows) != maxCompactBaseHints ||
		!reflect.DeepEqual(gotCache.compactBases, wantCache.compactBases) {
		t.Fatal("cold sample did not retain the same bounded base hints as the serial read")
	}
	firstBaseKey := store.motionPages.physicalRecordKey(store.recordKey(got.snapshot.Indexed[0]))
	var hintStats WorkTickSampleStats
	baseRows, err := accelerated.readCompactHints(ctx, backend, []string{firstBaseKey}, got.snapshot.Revision, gotCache.compactBases, &hintStats)
	if err != nil || len(baseRows) != 1 || !reflect.DeepEqual(baseRows[0], wantCache.compactBases.rows[firstBaseKey]) ||
		hintStats.CompactBaseHintReads != 1 || hintStats.CompactBaseHintReused != 1 {
		t.Fatalf("first batch hint was not usable for an exact proof: %+v %v", hintStats, err)
	}
	gotTopology, writer, err := got.topology.Topology(ctx, true)
	if err != nil || writer == nil || !reflect.DeepEqual(gotTopology, wantTopology) {
		t.Fatalf("final member/topology proof differs from serial: %+v, %v", gotTopology, err)
	}
	chosen := got.snapshot.Records[0]
	// Demonstrate that the read from the first wave carries a usable and
	// fenced native page/base proof for the successor's next commit.
	if updated, applied, err := writer.TryCommitPageGuarded(ctx, []Record{chosen}, time.Now(), time.Second, nil); err != nil ||
		!applied || len(updated) != 1 || updated[0].Authority != chosen.Authority ||
		updated[0].State.Position.X != chosen.State.Position.X+1 {
		t.Fatalf("successor guarded write failed: applied=%t rows=%+v err=%v", applied, updated, err)
	}
	if _, _, warm, err := accelerated.ListForStandbyColdMotionTick(ctx, actor, parallelism); err != nil ||
		warm.StandbyColdParallelBatches != 0 || warm.CompactGuardReuseRows == 0 {
		t.Fatalf("warm inventory did not return to guarded reuse: %+v %v", warm, err)
	}

	cold := openIndex()
	cancelCtx, cancel := context.WithCancel(ctx)
	gate, done = start(cancelCtx, cold)
	awaitParallel(gate)
	cancel()
	cancelled := <-done
	if !errors.Is(cancelled.err, context.Canceled) || cancelled.topology != nil || len(cancelled.snapshot.Indexed) != 0 ||
		cancelled.stats.StandbyColdParallelBatches != 0 || gate.active.Load() != 0 ||
		cold.cached.Load() != nil || cold.stickyMarkers.Load() != nil {
		t.Fatalf("cancelled inventory leaked work or proof: %+v", cancelled)
	}

	backend.gate = nil
	cold = openIndex()
	gate, done = start(ctx, cold)
	awaitParallel(gate)
	value, found, err := backend.Memory.Get(ctx, store.topologyKey())
	if err != nil || !found {
		t.Fatalf("read committed topology: %t %v", found, err)
	}
	// A freeze and thaw can change the compare revision without changing
	// public geometry. A newer control revision invalidates the inventory.
	if ok, err := backend.Memory.Transact(ctx, []authoritykv.Check{{Key: value.Key, Revision: value.Revision}},
		[]authoritykv.Write{{Key: value.Key, Data: value.Data}}); !ok || err != nil {
		t.Fatalf("advance topology revision: %t %v", ok, err)
	}
	close(gate.release)
	changed := <-done
	if !errors.Is(changed.err, ErrConflict) || changed.topology != nil || len(changed.snapshot.Indexed) != 0 ||
		changed.stats.StandbyColdParallelBatches != 0 || cold.cached.Load() != nil || cold.stickyMarkers.Load() != nil {
		t.Fatalf("stale inventory admitted after topology revision changed: %+v", changed)
	}
}
