package authority

import (
	"context"
	"errors"
	"io"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type rosterWatchFloorTestStore struct {
	*stickyWatchTestStore
	stampReads  int
	provenReads int
	oldStamp    *authoritykv.IdentifiedSnapshot
}

func (b *rosterWatchFloorTestStore) GetManyWithIdentity(ctx context.Context, keys []string) (authoritykv.IdentifiedSnapshot, error) {
	rows, err := b.Memory.ListPrefixChanges(ctx, "roster-floor-test-unused/", 1, 1, keys)
	if err != nil {
		return authoritykv.IdentifiedSnapshot{}, err
	}
	snapshot := authoritykv.IdentifiedSnapshot{Values: rows.Exact, Revision: rows.Revision, ClusterID: testStickyCluster}
	if slices.ContainsFunc(keys, func(key string) bool { return strings.Contains(key, "/"+workRosterStampStem) }) {
		b.stampReads++
		if b.oldStamp != nil {
			snapshot = *b.oldStamp
		}
		b.anchor = authoritykv.PrefixWatchPosition{ClusterID: snapshot.ClusterID, Revision: snapshot.Revision}
	}
	return snapshot, nil
}

func (b *rosterWatchFloorTestStore) ReadProven(ctx context.Context, keys []string, previous authoritykv.ReadProof) (authoritykv.ProvenRead, error) {
	b.provenReads++
	return b.stickyWatchTestStore.ReadProven(ctx, keys, previous)
}

func rosterWatchFloorFixture(t *testing.T) (*Store, *WorkIndex, *rosterWatchFloorTestStore, mesh.Identity) {
	t.Helper()
	ctx := context.Background()
	backend := &rosterWatchFloorTestStore{stickyWatchTestStore: newStickyWatchTestStore()}
	store, err := OpenStickyMotionPageGuardTopologyV2WideWithRosterStamp(ctx, backend, t.Name(), stickyBoundaryShape(), nil)
	if err != nil {
		t.Fatal(err)
	}
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	member := testMember("one", "west", "roster-floor")
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	actor := memberIdentity(member)
	t.Cleanup(index.StartStickyMarkerWatchWithRosterFloor(ctx, actor.Node, time.Second))
	return store, index, backend, actor
}

func TestRosterWatchFloorKeepsBehindStreamAndUsesOneExactRead(t *testing.T) {
	ctx := context.Background()
	store, index, backend, actor := rosterWatchFloorFixture(t)
	keeper := createMover(t, store, actor, 2)
	if _, err := store.RaiseEntityIDFloor(ctx, WideMotionPageWidth); err != nil {
		t.Fatal(err)
	}
	leaving := createMover(t, store, actor, 3)
	if _, _, _, err := index.ListForCompactMotionGuardReuse(ctx, actor); err != nil {
		t.Fatal(err)
	}
	another := createMover(t, store, actor, 4)
	backend.events = []authoritykv.PrefixWatchEvent{markerWatchPut(store.workKey(actor.Node, another.Authority.Entity), another.Revision)}
	first, _, stats, err := index.ListForCompactMotionGuardReuse(ctx, actor)
	if err != nil || stats.MarkerWatchFloorProofs != 1 || stats.MarkerWatchFloorRetained != 0 ||
		backend.stampReads != 1 || backend.provenReads != 0 || len(backend.starts) != 1 {
		t.Fatalf("initial stamp floor did not seed one stream: %+v %v", stats, err)
	}
	if _, err := store.RaiseEntityIDFloor(ctx, WideMotionPageWidth+20); err != nil {
		t.Fatal(err)
	}
	hit, proof, stats, err := index.ListForCompactMotionGuardReuse(ctx, actor)
	if err != nil || proof == nil || stats.MarkerRosterStampProofs != 1 ||
		hit.Revision <= first.Revision || index.markerWatch.Load().revision != first.Revision {
		t.Fatalf("stamp hit did not advance only the published roster: %+v %v", stats, err)
	}
	_, writer, err := proof.Topology(ctx, true)
	if err != nil || writer == nil {
		t.Fatalf("motion proof: %v", err)
	}
	moved, applied, err := writer.TryCommitPageGuarded(ctx, hit.Records[:1], time.Now(), time.Second, nil)
	if err != nil || !applied || len(moved) != 1 {
		t.Fatalf("write latest page position: %t %v", applied, err)
	}
	deleted, err := store.Commit(ctx, actor, leaving, Update{State: leaving.State, Deleted: true})
	if err != nil {
		t.Fatal(err)
	}
	state := index.markerWatch.Load()
	state.mu.Lock()
	interim, _, stats, err := index.ListForCompactMotionGuardReuse(ctx, actor)
	state.mu.Unlock()
	if err != nil || stats.MarkerDeltaProofs != 0 || len(interim.Indexed) != 2 || state.revision != first.Revision {
		t.Fatalf("expected a deletion fallback while the retained stream is occupied: %+v %v", stats, err)
	}
	replacement := createMover(t, store, actor, 5)
	backend.events = []authoritykv.PrefixWatchEvent{
		markerWatchDelete(store.workKey(actor.Node, leaving.Authority.Entity), deleted.Revision),
		markerWatchPut(store.workKey(actor.Node, replacement.Authority.Entity), replacement.Revision),
	}
	snapshot, topology, stats, err := index.ListForCompactMotionGuardReuse(ctx, actor)
	if err != nil || topology == nil || snapshot.Revision != backend.anchor.Revision || stats.MarkerWatchFloorRetained != 1 ||
		stats.MarkerWatchFloorProofs != 1 || stats.MarkerWatchDeletes != 1 || stats.MarkerWatchEvents != 2 ||
		stats.MarkerDeltaAttempts != 0 || stats.CompactGuardReuseRows < 1 || backend.stampReads != 4 ||
		backend.provenReads != 0 || len(backend.starts) != 1 || backend.streams[0].closed {
		t.Fatalf("existing stream did not prove the exact stamp read: starts=%d stats=%+v %v", len(backend.starts), stats, err)
	}
	if !slices.Equal(snapshot.Indexed, []foundation.EntityID{keeper.Authority.Entity, another.Authority.Entity, replacement.Authority.Entity}) {
		t.Fatalf("same-size replacement was lost: %v", snapshot.Indexed)
	}
	if snapshot.Records[0].State.Position != moved[0].State.Position || snapshot.Records[0].Revision != moved[0].Revision {
		t.Fatalf("watch proof reused a stale motion page: %+v", snapshot.Records[0])
	}
}

func TestRosterWatchFloorFailureFallsBackAndReconnects(t *testing.T) {
	for name, failure := range map[string]error{
		"compacted":           authoritykv.ErrSnapshotCompacted,
		"closed":              io.ErrUnexpectedEOF,
		"leader-disconnected": authoritykv.ErrUnavailable,
		"limited":             authoritykv.ErrReadLimit,
		"out-of-order":        nil,
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			store, index, backend, actor := rosterWatchFloorFixture(t)
			createMover(t, store, actor, 2)
			if _, _, _, err := index.ListForStickyMotionMarkerDelta(ctx, actor); err != nil {
				t.Fatal(err)
			}
			first, second := createMover(t, store, actor, 3), createMover(t, store, actor, 4)
			backend.progressErr = failure
			backend.events = []authoritykv.PrefixWatchEvent{
				markerWatchPut(store.workKey(actor.Node, second.Authority.Entity), second.Revision),
				markerWatchPut(store.workKey(actor.Node, first.Authority.Entity), first.Revision),
			}
			recovered, _, stats, err := index.ListForStickyMotionMarkerDelta(ctx, actor)
			if err != nil || len(recovered.Indexed) != 3 || recovered.Revision < backend.anchor.Revision ||
				stats.MarkerWatchFloorFallbacks != 1 || stats.MarkerWatchFloorProofs != 0 || stats.MarkerDeltaProofs != 1 ||
				!backend.streams[0].closed || backend.provenReads != 0 {
				t.Fatalf("failed stream published incomplete inventory or lost the floor: %+v %v", stats, err)
			}
			index.markerWatch.Load().retryAfter = time.Time{}
			third := createMover(t, store, actor, 5)
			backend.progressErr = nil
			backend.events = []authoritykv.PrefixWatchEvent{markerWatchPut(store.workKey(actor.Node, third.Authority.Entity), third.Revision)}
			reconnected, _, stats, err := index.ListForStickyMotionMarkerDelta(ctx, actor)
			if err != nil || len(reconnected.Indexed) != 4 || stats.MarkerWatchFloorProofs != 1 ||
				backend.provenReads != 0 || len(backend.starts) != 2 || backend.starts[1].Revision != recovered.Revision {
				t.Fatalf("didn't reconnect from the complete fallback: %+v %v", stats, err)
			}
		})
	}
}

func TestRosterWatchFloorAheadDoesNotRewindStream(t *testing.T) {
	ctx := context.Background()
	store, index, backend, actor := rosterWatchFloorFixture(t)
	createMover(t, store, actor, 2)
	if _, _, _, err := index.ListForStickyMotionMarkerDelta(ctx, actor); err != nil {
		t.Fatal(err)
	}
	second := createMover(t, store, actor, 3)
	keys := []string{store.memberKey(actor.Node), store.topologyKey(), store.placementModeKey(), store.workRosterStampKey(actor.Node)}
	older, err := backend.GetManyWithIdentity(ctx, keys)
	if err != nil {
		t.Fatal(err)
	}
	third := createMover(t, store, actor, 4)
	state := index.markerWatch.Load()
	// Another sampler may consume later watch events before this sampler
	// acquires the watch lock after its exact read.
	state.revision, state.clusterID = third.Revision, testStickyCluster
	state.stream = &workMarkerTestStream{through: func(authoritykv.PrefixWatchPosition) ([]authoritykv.PrefixWatchEvent, error) {
		t.Fatal("attempted a decreasing progress target")
		return nil, nil
	}}
	backend.oldStamp = &older
	backend.minimum = third.Revision
	result, _, stats, err := index.ListForStickyMotionMarkerDelta(ctx, actor)
	if err != nil || stats.MarkerWatchFloorAhead != 1 || stats.MarkerWatchAttempts != 0 || stats.MarkerWatchFloorProofs != 0 ||
		result.Revision < third.Revision || !slices.Contains(result.Indexed, second.Authority.Entity) ||
		state.revision != third.Revision || state.stream.(*workMarkerTestStream).closed || backend.provenReads != 0 {
		t.Fatalf("an ahead watch was reset or its floor was lost: %+v %v", stats, err)
	}
}

func TestRosterWatchFloorRejectsClusterAndOlderFallback(t *testing.T) {
	for _, clusterChanged := range []bool{false, true} {
		name := "rollback"
		if clusterChanged {
			name = "cluster"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			store, index, backend, actor := rosterWatchFloorFixture(t)
			createMover(t, store, actor, 2)
			baseline, _, _, err := index.ListForStickyMotionMarkerDelta(ctx, actor)
			if err != nil {
				t.Fatal(err)
			}
			createMover(t, store, actor, 3)
			backend.progressErr = authoritykv.ErrSnapshotCompacted
			if clusterChanged {
				backend.progressErr = authoritykv.ErrWatchClusterMismatch
			}
			backend.deltaOverride = &authoritykv.PrefixChangesSnapshot{Revision: baseline.Revision, ClusterID: testStickyCluster, Total: 1}
			_, _, _, err = index.ListForStickyMotionMarkerDelta(ctx, actor)
			if !errors.Is(err, ErrWorkIndexSchema) || errors.Is(err, authoritykv.ErrClusterChanged) != clusterChanged ||
				index.stickyMarkers.Load().revision != baseline.Revision || backend.provenReads != 0 {
				t.Fatalf("foreign stream or older fallback replaced a complete roster: %v", err)
			}
			if clusterChanged && backend.deltaReads != 0 {
				t.Fatal("cluster switch allowed a fallback read")
			}
		})
	}
}

func TestNativeRosterWatchFloorKeepsBehindStream(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_ETCD")
	if endpoint == "" {
		t.Skip("requires native etcd")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	backend, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	suffix, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenStickyMotionPageGuardTopologyV2WideWithRosterStamp(ctx, backend, "native-roster-floor-"+suffix, stickyBoundaryShape(), nil)
	if err != nil {
		t.Fatal(err)
	}
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	member := testMember("one", "west", "native-roster-floor")
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	actor := memberIdentity(member)
	stop := index.StartStickyMarkerWatchWithRosterFloor(ctx, actor.Node, 2*time.Second)
	defer stop()
	createMover(t, store, actor, 2)
	if _, _, _, err := index.ListForStickyMotionMarkerDelta(ctx, actor); err != nil {
		t.Fatal(err)
	}
	createMover(t, store, actor, 3)
	first, _, stats, err := index.ListForStickyMotionMarkerDelta(ctx, actor)
	if err != nil || stats.MarkerWatchFloorProofs != 1 {
		t.Fatalf("native initial floor: %+v %v", stats, err)
	}
	stream := index.markerWatch.Load().stream
	if _, err := store.RaiseEntityIDFloor(ctx, 20); err != nil {
		t.Fatal(err)
	}
	hit, _, stats, err := index.ListForStickyMotionMarkerDelta(ctx, actor)
	if err != nil || stats.MarkerRosterStampProofs != 1 || hit.Revision <= first.Revision {
		t.Fatalf("native stamp hit: %+v %v", stats, err)
	}
	latest := createMover(t, store, actor, 4)
	got, _, stats, err := index.ListForStickyMotionMarkerDelta(ctx, actor)
	if err != nil || stats.MarkerWatchFloorProofs != 1 || stats.MarkerWatchFloorRetained != 1 ||
		stats.MarkerDeltaAttempts != 0 || index.markerWatch.Load().stream != stream ||
		!slices.Contains(got.Indexed, latest.Authority.Entity) || got.Revision < latest.Revision {
		t.Fatalf("native retained stream failed: %+v %v", stats, err)
	}
}
