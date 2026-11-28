package authority

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func stickyMotionWatchFixture(t *testing.T, kv authoritykv.Store, count int) (*Store, *WorkIndex, mesh.Identity, mesh.Identity) {
	t.Helper()
	ctx := context.Background()
	nonce, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	layout := mesh.Topology{Bounds: topologyBounds, Assignments: topologyAssignments(10, "one")}
	store, err := OpenStickyTopology(ctx, kv, "sticky-motion-watch-"+nonce, layout)
	if err != nil {
		t.Fatal(err)
	}
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	west, east := testMember("one", "west", "first"), testMember("two", "east", "first")
	for _, member := range []mesh.Member{west, east} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	for range count {
		createMover(t, store, memberIdentity(west), 9)
	}
	return store, index, memberIdentity(west), memberIdentity(east)
}

func assertStickyMotionWatchSample(t *testing.T, index *WorkIndex, actor mesh.Identity,
	proved bool, count int,
) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats) {
	t.Helper()
	rows, topology, stats, err := index.ListForStickyMotionWatch(context.Background(), actor)
	if err != nil || len(rows.Records) != count || topology == nil || rows.Revision <= 0 ||
		(stats.MarkerWatchProofs > 0) != proved || stats.CanonicalRequests == 0 || stats.FusionUsed {
		t.Fatalf("incorrect complete inventory: rows=%d revision=%d proof=%t stats=%+v err=%v",
			len(rows.Records), rows.Revision, proved, stats, err)
	}
	if (stats.FullMarkerRows > 0) == proved {
		t.Fatalf("marker proof and full prefix are not alternative paths: %+v", stats)
	}
	return rows, topology, stats
}

func TestStickyMotionWatchFallsBackAndResumes(t *testing.T) {
	ctx := context.Background()
	memory := authoritykv.NewMemory()
	backend := &workWatchBackend{Memory: memory}
	const count = maxFusedWorkHot + 5
	s, w, west, _ := stickyMotionWatchFixture(t, backend, count)
	before, _, _ := assertStickyMotionWatchSample(t, w, west, false, count)
	t.Cleanup(w.StartEventMarkerWatch(ctx, west.Node, time.Second))

	// A malformed or interrupted multi-page seed cannot provide even a
	// partially useful inventory. The baseline path still loads every row.
	backend.page = func(string, string, int64, int) (authoritykv.SnapshotPage, error) {
		return authoritykv.SnapshotPage{ClusterID: 37, Revision: before.Revision, More: true}, nil
	}
	_, _, failed := assertStickyMotionWatchSample(t, w, west, false, count)
	if failed.MarkerWatchAttempts != 1 || failed.MarkerWatchFallbacks != 1 {
		t.Fatalf("incomplete seed was not classified as fallback: %+v", failed)
	}
	state := w.markerWatch.Load()
	state.retryAfter = time.Time{}
	backend.page = func(prefix, after string, revision int64, limit int) (authoritykv.SnapshotPage, error) {
		if after != "" || revision != 0 || limit < count {
			t.Fatalf("unexpected reseed request: %q at %d limit %d", after, revision, limit)
		}
		rows, head, err := memory.ListRevision(ctx, prefix)
		return authoritykv.SnapshotPage{ClusterID: 37, Revision: head, Values: rows}, err
	}
	backend.read = func(keys []string) (authoritykv.ProvenRead, error) {
		_, values, revision, err := memory.ListWithExact(ctx, "unused", 1, keys)
		return authoritykv.ProvenRead{Proof: authoritykv.ReadProof{ClusterID: 37}, Revision: revision, Values: values}, err
	}
	var opened int
	var stream *workMarkerTestStream
	progressFailure := error(context.DeadlineExceeded)
	backend.open = func(_ string, _ authoritykv.PrefixWatchPosition) (authoritykv.PrefixWatch, error) {
		opened++
		stream = &workMarkerTestStream{through: func(authoritykv.PrefixWatchPosition) ([]authoritykv.PrefixWatchEvent, error) {
			return nil, progressFailure
		}}
		return stream, nil
	}
	first, _, resumed := assertStickyMotionWatchSample(t, w, west, true, count)
	if resumed.MarkerWatchAttempts != 1 || opened != 1 || !slices.Equal(first.Indexed, before.Indexed) {
		t.Fatalf("quiet reseed did not restore the complete inventory: %+v opened=%d", resumed, opened)
	}
	// A new committed work member advances advertised control revision. A
	// stalled Watch cannot certify that new member; the fallback must see it.
	extra := createMover(t, s, west, 8)
	fresh, _, failed := assertStickyMotionWatchSample(t, w, west, false, count+1)
	if !stream.closed || failed.MarkerWatchFallbacks != 1 || !slices.Contains(fresh.Indexed, extra.Authority.Entity) {
		t.Fatalf("progress loss omitted a canonical member: %+v closed=%t", failed, stream.closed)
	}
	_, _, backoff := assertStickyMotionWatchSample(t, w, west, false, count+1)
	if backoff.MarkerWatchAttempts != 0 {
		t.Fatalf("failed Watch retried despite backoff: %+v", backoff)
	}
	state.retryAfter = time.Time{}
	_, _, resumed = assertStickyMotionWatchSample(t, w, west, true, count+1)
	if resumed.MarkerWatchFallbacks != 0 || opened != 2 {
		t.Fatalf("replacement stream did not recover: %+v opened=%d", resumed, opened)
	}
	progressFailure = authoritykv.ErrUnavailable
	extra = createMover(t, s, west, 7)
	fresh, _, failed = assertStickyMotionWatchSample(t, w, west, false, count+2)
	if !stream.closed || failed.MarkerWatchFallbacks != 1 || !slices.Contains(fresh.Indexed, extra.Authority.Entity) {
		t.Fatalf("disconnected Watch omitted a canonical member: %+v closed=%t", failed, stream.closed)
	}
	state.retryAfter = time.Time{}
	_, _, resumed = assertStickyMotionWatchSample(t, w, west, true, count+2)
	if resumed.MarkerWatchFallbacks != 0 || opened != 3 {
		t.Fatalf("disconnected stream did not recover: %+v opened=%d", resumed, opened)
	}
}

func TestNativeStickyMotionWatchFencesOldOwnerAndAppliesOffloadDelete(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_ETCD")
	if endpoint == "" {
		t.Skip("requires native etcd")
	}
	ctx := context.Background()
	backend, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	const count = maxFusedWorkHot + 5
	s, w, west, east := stickyMotionWatchFixture(t, backend, count)
	assertStickyMotionWatchSample(t, w, west, false, count)
	t.Cleanup(w.StartEventMarkerWatch(ctx, west.Node, time.Second))
	observed, proof, _ := assertStickyMotionWatchSample(t, w, west, true, count)
	top, writer, err := proof.Topology(ctx, true)
	if err != nil || !top.Topology.StickyOwnership || writer == nil || top.Revision > observed.Revision {
		t.Fatalf("incoherent final canonical topology proof: %+v %v", top, err)
	}
	now := time.Unix(6_000, 0)
	moved, err := writer.Commit(ctx, observed.Records[:1], now, time.Second)
	if err != nil || len(moved) != 1 || moved[0].State.Position.X != 10 ||
		moved[0].Authority.Node != west.Node || moved[0].Authority.Epoch != observed.Records[0].Authority.Epoch {
		t.Fatalf("sticky motion violated spatial or authority invariants: %+v %v", moved, err)
	}
	original, err := s.Commit(ctx, west, moved[0], Update{State: moving(moved[0].State, 9)})
	if err != nil {
		t.Fatal(err)
	}
	offload := Migration{ID: OffloadMigrationID("watched-offload"), Target: east, TargetCell: "east",
		GeometryVersion: top.Topology.EffectiveGeometryVersion(), Destination: original.State}
	record, err := s.Begin(ctx, west, original, offload)
	if err != nil {
		t.Fatal(err)
	}
	for _, next := range []struct {
		actor mesh.Identity
		stage Stage
	}{{west, Frozen}, {west, Transferring}, {east, TargetReady}, {west, Committing}, {west, Committed}} {
		record, err = s.AdvanceFrom(ctx, next.actor, record, next.stage)
		if err != nil {
			t.Fatalf("advance offload %s: %v", next.stage, err)
		}
	}
	if record.Authority.Node != east.Node || record.State.Position.X != 9 ||
		record.Authority.Epoch != original.Authority.Epoch+1 || record.Fencing == original.Fencing {
		t.Fatalf("offload did not keep physical position and replace authority: %+v", record)
	}
	latest, _, stats := assertStickyMotionWatchSample(t, w, west, true, count-1)
	if stats.MarkerWatchDeletes != 1 || slices.Contains(latest.Indexed, record.Authority.Entity) {
		t.Fatalf("watch did not consume the committed source membership delete: %+v", stats)
	}
	restarted := testMember("one", "west", "second")
	if err := s.Attach(ctx, restarted); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Commit(ctx, observed.Records[1:2], now, time.Second); !errors.Is(err, ErrFenced) {
		t.Fatalf("old MotionWriter survived source incarnation change: %v", err)
	}
	newest, proof, _ := assertStickyMotionWatchSample(t, w, west, true, count-1)
	if _, writer, err := proof.Topology(ctx, true); writer != nil || !errors.Is(err, ErrFenced) || newest.Revision < latest.Revision {
		t.Fatalf("stale actor obtained a writer from Watch inventory: %v", err)
	}
	if _, err := s.Commit(ctx, west, original, Update{State: moving(original.State, 11)}); !errors.Is(err, ErrFenced) {
		t.Fatalf("old actor modified offloaded record: %v", err)
	}
}

func TestStickyMotionWatchRetainsFusedPriority(t *testing.T) {
	ctx := context.Background()
	backend := &workWatchBackend{Memory: authoritykv.NewMemory()}
	_, index, actor, _ := stickyMotionWatchFixture(t, backend, 1)
	first, _, _ := assertStickyMotionWatchSample(t, index, actor, false, 1)
	t.Cleanup(index.StartEventMarkerWatch(ctx, actor.Node, time.Second))
	work, _, stats, err := index.ListForStickyMotionWatch(ctx, actor)
	if err != nil || !stats.FusionAttempted || !stats.FusionUsed || stats.MarkerWatchAttempts != 0 ||
		!slices.Equal(work.Indexed, first.Indexed) {
		t.Fatalf("normal fitting path skipped the fused attempt: %+v %v", stats, err)
	}
}
