package authority

import (
	"context"
	"errors"
	"io"
	"os"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type stickyWatchTestStore struct {
	*stickyDeltaTestBackend
	starts       []authoritykv.PrefixWatchPosition
	streams      []*workMarkerTestStream
	anchor       authoritykv.PrefixWatchPosition
	anchorKeys   []string
	events       []authoritykv.PrefixWatchEvent
	progressErr  error
	otherCluster bool
	raiseAnchor  bool
}

func newStickyWatchTestStore() *stickyWatchTestStore {
	return &stickyWatchTestStore{stickyDeltaTestBackend: &stickyDeltaTestBackend{Memory: authoritykv.NewMemory()}}
}

func (b *stickyWatchTestStore) ReadProven(ctx context.Context, keys []string, prior authoritykv.ReadProof) (authoritykv.ProvenRead, error) {
	if prior.ClusterID != 0 {
		return authoritykv.ProvenRead{}, errors.New("sticky watch must read current anchor keys")
	}
	// Read the exact keys and current revision under one Memory lock.
	rows, err := b.Memory.ListPrefixChanges(ctx, "watch-fixture-unused/", 1, 1, keys)
	if err != nil {
		return authoritykv.ProvenRead{}, err
	}
	b.anchor = authoritykv.PrefixWatchPosition{ClusterID: testStickyCluster, Revision: rows.Revision}
	if b.otherCluster {
		b.anchor.ClusterID++
	}
	if b.raiseAnchor {
		b.anchor.Revision++
	}
	b.anchorKeys = slices.Clone(keys)
	return authoritykv.ProvenRead{Proof: authoritykv.ReadProof{ClusterID: b.anchor.ClusterID},
		Revision: b.anchor.Revision, Values: rows.Exact}, nil
}

func (b *stickyWatchTestStore) OpenPrefixWatch(_ context.Context, _ string, after authoritykv.PrefixWatchPosition) (authoritykv.PrefixWatch, error) {
	b.starts = append(b.starts, after)
	stream := &workMarkerTestStream{through: func(target authoritykv.PrefixWatchPosition) ([]authoritykv.PrefixWatchEvent, error) {
		if target != b.anchor {
			return nil, errors.New("proof revision differs from the linearizable exact read")
		}
		return b.events, b.progressErr
	}}
	b.streams = append(b.streams, stream)
	return stream, nil
}

func TestStickyMarkerWatchProvesCurrentInventory(t *testing.T) {
	ctx := context.Background()
	backend := newStickyWatchTestStore()
	const count = maxFusedWorkHot + 1
	store, work, source, _ := stickyMotionDeltaFixture(t, backend, count)
	stop := work.StartStickyMarkerWatch(ctx, source.Node, time.Second)
	t.Cleanup(stop)
	first, _, _ := assertStickyMotionDeltaSample(t, work, source, false, count)
	old := first.Records[0]
	deleted, err := store.Commit(ctx, source, old, Update{State: old.State, Deleted: true})
	if err != nil {
		t.Fatal(err)
	}
	added := createMover(t, store, source, 8)
	backend.events = []authoritykv.PrefixWatchEvent{
		markerWatchDelete(store.workKey(source.Node, old.Authority.Entity), deleted.Revision),
		markerWatchPut(store.workKey(source.Node, added.Authority.Entity), added.Revision),
	}
	current, proof, stats, err := work.ListForStickyMotionMarkerDelta(ctx, source)
	if err != nil || proof == nil || stats.MarkerWatchProofs != 1 || stats.MarkerWatchDeletes != 1 ||
		stats.MarkerDeltaAttempts != 0 || stats.FullMarkerRows != 0 || current.Revision != backend.anchor.Revision {
		t.Fatalf("watch did not replace the marker range: %+v %v", stats, err)
	}
	if len(current.Indexed) != count || slices.Contains(current.Indexed, old.Authority.Entity) ||
		!slices.Contains(current.Indexed, added.Authority.Entity) {
		t.Fatal("the watch failed to apply a same-count membership change")
	}
	if len(backend.starts) != 1 || backend.starts[0] != (authoritykv.PrefixWatchPosition{ClusterID: testStickyCluster, Revision: first.Revision}) ||
		!slices.Equal(backend.anchorKeys, []string{store.memberKey(source.Node), store.topologyKey()}) {
		t.Fatalf("wrong seed or anchor: %v %v", backend.starts, backend.anchorKeys)
	}
	if _, writer, err := proof.Topology(ctx, true); err != nil || writer == nil {
		t.Fatalf("watch did not leave a usable motion fence: %v", err)
	}
	stop()
	if !backend.streams[0].closed || work.markerWatch.Load() != nil {
		t.Fatal("worker shutdown left the stream active")
	}
}

func TestStickyMarkerWatchFallsBackAndRestarts(t *testing.T) {
	for _, failure := range []error{authoritykv.ErrSnapshotCompacted, io.ErrUnexpectedEOF, context.DeadlineExceeded} {
		t.Run(failure.Error(), func(t *testing.T) {
			ctx := context.Background()
			backend := newStickyWatchTestStore()
			const count = maxFusedWorkHot + 1
			store, work, source, _ := stickyMotionDeltaFixture(t, backend, count)
			stop := work.StartStickyMarkerWatch(ctx, source.Node, time.Second)
			t.Cleanup(stop)
			_, _, _ = assertStickyMotionDeltaSample(t, work, source, false, count)

			// Make the exact anchor newer even when the marker prefix is quiet.
			added := createMover(t, store, source, 8)
			backend.progressErr = failure
			current, proof, stats, err := work.ListForStickyMotionMarkerDelta(ctx, source)
			if err != nil || proof == nil || stats.MarkerWatchProofs != 0 || stats.MarkerWatchFallbacks != 1 ||
				stats.MarkerDeltaProofs != 1 || !backend.streams[0].closed || !slices.Contains(current.Indexed, added.Authority.Entity) {
				t.Fatalf("failed Watch proof did not defer to the complete delta: %+v %v", stats, err)
			}
			work.markerWatch.Load().retryAfter = time.Time{}
			backend.progressErr = nil
			_, _, stats, err = work.ListForStickyMotionMarkerDelta(ctx, source)
			if err != nil || len(backend.starts) != 2 || backend.starts[1].Revision != current.Revision ||
				stats.MarkerWatchProofs != 1 || stats.MarkerDeltaAttempts != 0 {
				t.Fatalf("stream did not resume from the fallback inventory: %+v %v", stats, err)
			}
		})
	}
}

func TestStickyMarkerWatchFencesClusterOrRevisionChange(t *testing.T) {
	for _, tc := range []struct {
		name         string
		otherCluster bool
	}{
		{name: "older fallback"},
		{name: "other cluster", otherCluster: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			backend := newStickyWatchTestStore()
			const count = maxFusedWorkHot + 1
			_, work, source, _ := stickyMotionDeltaFixture(t, backend, count)
			stop := work.StartStickyMarkerWatch(ctx, source.Node, time.Second)
			t.Cleanup(stop)
			_, _, _ = assertStickyMotionDeltaSample(t, work, source, false, count)
			base := work.stickyMarkers.Load()
			backend.raiseAnchor, backend.otherCluster = true, tc.otherCluster
			backend.progressErr = context.DeadlineExceeded

			_, proof, stats, err := work.ListForStickyMotionMarkerDelta(ctx, source)
			if !errors.Is(err, ErrWorkIndexSchema) || proof != nil || work.stickyMarkers.Load() != base || !backend.streams[0].closed ||
				stats.MarkerWatchFallbacks != 1 {
				t.Fatalf("failed anchor admitted a write witness: %+v %v", stats, err)
			}
			if tc.otherCluster {
				stop()
				_, proof, _, err = work.ListForStickyMotionMarkerDelta(ctx, source)
				if !errors.Is(err, authoritykv.ErrClusterChanged) || proof != nil {
					t.Fatalf("foreign cluster did not fence subsequent reads: %v", err)
				}
			}
		})
	}
}

func TestStickyMarkerWatchRespectsRetentionLimit(t *testing.T) {
	for _, limit := range []struct {
		name    string
		rows    int
		markers int
	}{
		{"default", 0, baseWorkMarkerRows},
		{"expanded", mesh.MaxWorkCacheRows, mesh.MaxWorkCacheRows},
	} {
		t.Run(limit.name, func(t *testing.T) {
			testStickyMarkerWatchRespectsRetentionLimit(t, limit.rows, limit.markers)
		})
	}
}

func testStickyMarkerWatchRespectsRetentionLimit(t *testing.T, rows, limit int) {
	t.Helper()
	ctx := context.Background()
	backend := newStickyWatchTestStore()
	store, work, source, _ := stickyMotionDeltaFixture(t, backend, 1)
	work.cacheRows = rows
	stop := work.StartStickyMarkerWatch(ctx, source.Node, time.Second)
	t.Cleanup(stop)
	base := &eventWorkMarkers{node: source.Node, clusterID: testStickyCluster, revision: 2,
		rows: make([]eventWorkMarker, limit)}
	for i := range base.rows {
		base.rows[i] = eventWorkMarker{id: foundation.EntityID(i + 1), revision: base.revision}
	}
	backend.events = []authoritykv.PrefixWatchEvent{markerWatchPut(store.workKey(source.Node, foundation.EntityID(limit+1)), base.revision+1)}
	var stats WorkTickSampleStats
	got, err := work.readStickyMarkerWatch(ctx, store.workPrefix(source.Node), base, nil, eventMarkerRead{}, &stats)
	if err != nil || got.proved || got.minimum != backend.anchor.Revision || stats.MarkerWatchFallbacks != 1 || !backend.streams[0].closed {
		t.Fatalf("oversized Watch result was accepted: %+v %v", stats, err)
	}
	work.markerWatch.Load().retryAfter = time.Time{}
	base.rows = nil // An identified full scan could not retain all the rows.
	got, err = work.readStickyMarkerWatch(ctx, store.workPrefix(source.Node), base, nil, eventMarkerRead{}, &stats)
	if err != nil || got.proved || len(backend.starts) != 1 {
		t.Fatalf("started from an incomplete baseline: %v", err)
	}
}

func TestV2StickyMarkerWatchUsesCurrentGuardAndPage(t *testing.T) {
	ctx := context.Background()
	backend := newStickyWatchTestStore()
	store, err := OpenStickyMotionPageGuardTopologyV2(ctx, backend, "v2-sticky-marker-watch", stickyBoundaryShape())
	if err != nil {
		t.Fatal(err)
	}
	work, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	west := testMember("one", "west", "watch-v2-west")
	if err := store.Attach(ctx, west); err != nil {
		t.Fatal(err)
	}
	source := mesh.Identity{Node: west.Node, Incarnation: west.Incarnation}
	first := createMover(t, store, source, 2)
	stop := work.StartStickyMarkerWatch(ctx, source.Node, time.Second)
	t.Cleanup(stop)
	_, _, stats, err := work.ListForCompactMotionGuardReuse(ctx, source)
	if err != nil || stats.CompactGuardReuseRows != 0 || stats.FullMarkerRows != 1 {
		t.Fatalf("initial V2 inventory failed: %+v %v", stats, err)
	}
	page, guard := store.motionPages.pageKey(source.Node, first.Authority.Entity), store.motionPages.baseGuardKey(source.Node, first.Authority.Entity)
	current, proof, stats, err := work.ListForCompactMotionGuardReuse(ctx, source)
	if err != nil || proof == nil || current.Revision != backend.anchor.Revision || stats.MarkerWatchProofs != 1 ||
		stats.CompactGuardReuseRows != 1 || stats.CanonicalRequests != 0 || stats.MarkerDeltaAttempts != 0 ||
		!slices.Equal(backend.anchorKeys, []string{store.memberKey(source.Node), store.topologyKey(), page, guard}) {
		t.Fatalf("V2 Watch did not prove both physical keys at the exact control revision: %+v %v", stats, err)
	}
	_, writer, err := proof.Topology(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	moved, applied, err := writer.TryCommitPageGuarded(ctx, current.Records, now, time.Second, nil)
	if err != nil || !applied || len(moved) != 1 || moved[0].State.Position.X <= first.State.Position.X {
		t.Fatalf("V2 Guard proof did not authorize a current page update: %t %v", applied, err)
	}
	current, proof, stats, err = work.ListForCompactMotionGuardReuse(ctx, source)
	if err != nil || proof == nil || stats.MarkerWatchProofs != 1 || stats.CompactGuardReuseRows != 1 ||
		current.Records[0].Revision != moved[0].Revision {
		t.Fatalf("next proof lost the current compressed page: %+v %v", stats, err)
	}
	_, writer, err = proof.Topology(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	state := moved[0].State
	velocity := foundation.Vec2{X: 2}
	if err := state.ApplyKinematics(entity.Command{Target: first.Authority.Entity, Kind: entity.SetVelocity, Vector: velocity}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit(ctx, source, moved[0], Update{State: state}); err != nil {
		t.Fatal(err)
	}
	if _, applied, err := writer.TryCommitPageGuarded(ctx, current.Records, now.Add(time.Second), time.Second, nil); err != nil || applied {
		t.Fatalf("older Guard witness survived a base mutation: %t %v", applied, err)
	}
	current, _, stats, err = work.ListForCompactMotionGuardReuse(ctx, source)
	if err != nil || stats.MarkerWatchProofs != 1 || stats.CompactGuardReuseRows != 0 || stats.CompactGuardReuseMissRows != 1 ||
		stats.CanonicalRequests == 0 || current.Records[0].State.Velocity != velocity {
		t.Fatalf("new Guard did not force an identified base reread: %+v %v", stats, err)
	}
}

func TestNativeV2StickyMarkerWatchAnchorsCommittedPage(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_ETCD")
	if endpoint == "" {
		t.Skip("requires native etcd")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	backend, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	nonce, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenStickyMotionPageGuardTopologyV2(ctx, backend, "native-v2-marker-watch-"+nonce, stickyBoundaryShape())
	if err != nil {
		t.Fatal(err)
	}
	work, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	west := testMember("one", "west", "native-watch-v2-west")
	if err := store.Attach(ctx, west); err != nil {
		t.Fatal(err)
	}
	source := memberIdentity(west)
	createMover(t, store, source, 2)
	stop := work.StartStickyMarkerWatch(ctx, source.Node, time.Second)
	defer stop()
	first, proof, _, err := work.ListForCompactMotionGuardReuse(ctx, source)
	if err != nil || proof == nil || len(first.Records) != 1 {
		t.Fatalf("failed to establish a current baseline: %v", err)
	}
	_, writer, err := proof.Topology(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	moved, applied, err := writer.TryCommitPageGuarded(ctx, first.Records, time.Now(), time.Second, nil)
	if err != nil || !applied || len(moved) != 1 {
		t.Fatalf("failed to create a new physical page: %t %v", applied, err)
	}
	current, _, stats, err := work.ListForCompactMotionGuardReuse(ctx, source)
	if err != nil || stats.MarkerWatchProofs != 1 || stats.CompactGuardReuseRows != 1 || stats.CanonicalRequests != 0 ||
		len(current.Records) != 1 || current.Records[0].Revision != moved[0].Revision || current.Revision <= first.Revision {
		t.Fatalf("native watch did not prove the newer page and quiet marker scope: %+v %v", stats, err)
	}
	added := createMover(t, store, source, 4)
	current, _, stats, err = work.ListForCompactMotionGuardReuse(ctx, source)
	if err != nil || stats.MarkerWatchProofs != 1 || stats.MarkerWatchEvents != 1 ||
		!slices.Contains(current.Indexed, added.Authority.Entity) {
		t.Fatalf("native progress did not account for a new physical marker: %+v %v", stats, err)
	}
}
