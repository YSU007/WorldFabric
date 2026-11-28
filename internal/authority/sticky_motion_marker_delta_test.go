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

func stickyMotionDeltaFixture(t *testing.T, kv authoritykv.Store, count int) (*Store, *WorkIndex, mesh.Identity, mesh.Identity) {
	t.Helper()
	ctx := context.Background()
	nonce, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	layout := mesh.Topology{Bounds: topologyBounds, Assignments: topologyAssignments(10, "one")}
	store, err := OpenStickyTopology(ctx, kv, "sticky-motion-delta-"+nonce, layout)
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

func assertStickyMotionDeltaSample(t *testing.T, index *WorkIndex, actor mesh.Identity,
	proved bool, count int,
) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats) {
	t.Helper()
	rows, topology, stats, err := index.ListForStickyMotionMarkerDelta(context.Background(), actor)
	if err != nil || len(rows.Records) != count || topology == nil || rows.Revision <= 0 ||
		(stats.MarkerDeltaProofs > 0) != proved || stats.CanonicalRequests == 0 || stats.FusionUsed ||
		stats.MarkerWatchAttempts != 0 || stats.MarkerDepartureChecks != 0 {
		t.Fatalf("incorrect complete inventory: rows=%d revision=%d proof=%t stats=%+v err=%v",
			len(rows.Records), rows.Revision, proved, stats, err)
	}
	if (stats.FullMarkerRows > 0) == proved {
		t.Fatalf("proof and full prefix are not alternative paths: %+v", stats)
	}
	return rows, topology, stats
}

type stickyDeltaTestBackend struct {
	*authoritykv.Memory
	minimum int64
}

func (b *stickyDeltaTestBackend) ListPrefixChanges(ctx context.Context, prefix string, after int64, limit int, keys []string) (authoritykv.PrefixChangesSnapshot, error) {
	if b.minimum != 0 {
		return authoritykv.PrefixChangesSnapshot{Revision: b.minimum}, authoritykv.ErrReadLimit
	}
	return b.Memory.ListPrefixChanges(ctx, prefix, after, limit, keys)
}

func TestStickyMotionMarkerDeltaBaseAndFallbackRevision(t *testing.T) {
	ctx := context.Background()
	const count = maxFusedWorkHot + 5
	backend := &stickyDeltaTestBackend{Memory: authoritykv.NewMemory()}
	s, w, west, east := stickyMotionDeltaFixture(t, backend, count)
	// A side cache built by event poll can never be used as the baseline.
	eventBase := &eventWorkMarkers{node: west.Node, revision: 1 << 40, rows: []eventWorkMarker{}}
	w.eventMarkers.Store(eventBase)
	first, _, firstStats := assertStickyMotionDeltaSample(t, w, west, false, count)
	base := w.stickyMarkers.Load()
	if firstStats.MarkerDeltaAttempts != 0 || base == nil || base.node != west.Node || base.revision != first.Revision ||
		len(base.rows) != count || w.eventMarkers.Load() != eventBase {
		t.Fatalf("initial full scan was not admitted into the separate marker cache: %+v", firstStats)
	}
	_, _, stable := assertStickyMotionDeltaSample(t, w, west, true, count)
	if stable.MarkerDeltaAttempts != 1 || stable.MarkerDeltaRows != 0 {
		t.Fatalf("stable marker cohort did not get a bounded proof: %+v", stable)
	}

	backend.minimum = first.Revision + 1
	if _, _, stats, err := w.ListForStickyMotionMarkerDelta(ctx, west); !errors.Is(err, ErrWorkIndexSchema) || stats.MarkerDeltaFallbacks != 1 {
		t.Fatalf("older full fallback replaced delta storage horizon: %+v %v", stats, err)
	}
	if w.stickyMarkers.Load() != base {
		t.Fatal("an older full fallback was published")
	}
	newRow := createMover(t, s, west, 8)
	fresh, _, limited := assertStickyMotionDeltaSample(t, w, west, false, count+1)
	if limited.MarkerDeltaFallbacks != 1 || fresh.Revision < backend.minimum || !slices.Contains(fresh.Indexed, newRow.Authority.Entity) {
		t.Fatalf("read-limited fallback missed new canonical member: %+v", limited)
	}
	backend.minimum = 0
	resumed, _, _ := assertStickyMotionDeltaSample(t, w, west, true, count+1)
	if !slices.Equal(fresh.Indexed, resumed.Indexed) {
		t.Fatal("proof changed the reseeded full inventory")
	}
	eastResult, _, stats, err := w.ListForStickyMotionMarkerDelta(ctx, east)
	if err != nil || len(eastResult.Indexed) != 0 || stats.MarkerDeltaAttempts != 0 {
		t.Fatalf("another node reused the retained west prefix: %+v %v", stats, err)
	}
}

func TestStickyMotionMarkerDeltaRetainsSmallFusion(t *testing.T) {
	ctx := context.Background()
	s, w, actor, _ := stickyMotionDeltaFixture(t, authoritykv.NewMemory(), 0)
	empty, _, first, err := w.ListForStickyMotionMarkerDelta(ctx, actor)
	base := w.stickyMarkers.Load()
	if err != nil || first.MarkerDeltaAttempts != 0 || base == nil || base.rows == nil || len(base.rows) != 0 ||
		base.revision != empty.Revision || base.node != actor.Node {
		t.Fatalf("empty work prefix did not seed a complete baseline: %+v %v", first, err)
	}
	mover := createMover(t, s, actor, 9)
	if _, _, _, err := w.ListForStickyMotionMarkerDelta(ctx, actor); err != nil {
		t.Fatal(err)
	}
	work, _, stats, err := w.ListForStickyMotionMarkerDelta(ctx, actor)
	if err != nil || !stats.FusionAttempted || !stats.FusionUsed || stats.MarkerDeltaAttempts != 0 ||
		len(work.Indexed) != 1 || work.Indexed[0] != mover.Authority.Entity {
		t.Fatalf("normal fitting path skipped the fused attempt: %+v %v", stats, err)
	}
}

func TestNativeStickyMotionMarkerDeltaProvesMovementAndFallsBackForOffload(t *testing.T) {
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
	s, w, west, east := stickyMotionDeltaFixture(t, backend, count)
	assertStickyMotionDeltaSample(t, w, west, false, count)
	observed, proof, _ := assertStickyMotionDeltaSample(t, w, west, true, count)
	top, writer, err := proof.Topology(ctx, true)
	if err != nil || !top.Topology.StickyOwnership || writer == nil || top.Revision > observed.Revision {
		t.Fatalf("incoherent final canonical topology proof: %+v %v", top, err)
	}
	now := time.Unix(6_000, 0)
	moved, err := writer.Commit(ctx, observed.Records[:1], now, time.Second)
	if err != nil || len(moved) != 1 || moved[0].State.Position.X != 10 ||
		moved[0].Authority != observed.Records[0].Authority {
		t.Fatalf("motion changed authority across a physical boundary: %+v %v", moved, err)
	}
	afterMove, _, change := assertStickyMotionDeltaSample(t, w, west, true, count)
	if change.MarkerDeltaRows != 0 || afterMove.Records[0].Revision != moved[0].Revision {
		t.Fatalf("inventory proof reused old canonical motion: %+v", change)
	}
	offload := Migration{ID: OffloadMigrationID("delta-offload"), Target: east, TargetCell: "east",
		GeometryVersion: top.Topology.EffectiveGeometryVersion(), Destination: moved[0].State}
	record, err := s.Begin(ctx, west, moved[0], offload)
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
	if record.Authority.Node != east.Node || record.State.Position != moved[0].State.Position ||
		record.Authority.Epoch != moved[0].Authority.Epoch+1 || record.Fencing == moved[0].Fencing {
		t.Fatalf("offload did not preserve physical position and replace authority: %+v", record)
	}

	// Delete and add both occurred after the prior sample. The independently
	// counted live total is unchanged, but the union contains one extra key.
	replacement := createMover(t, s, west, 8)
	restarted := testMember("one", "west", "second")
	if err := s.Attach(ctx, restarted); err != nil {
		t.Fatal(err)
	}
	latest, proof, stats := assertStickyMotionDeltaSample(t, w, west, false, count)
	if stats.MarkerDeltaAttempts != 1 || stats.MarkerDeltaFallbacks != 1 || stats.MarkerDeltaRows != 1 ||
		slices.Contains(latest.Indexed, record.Authority.Entity) || !slices.Contains(latest.Indexed, replacement.Authority.Entity) {
		t.Fatalf("equal-count replacement did not force complete marker inventory: %+v", stats)
	}
	if _, stale, err := proof.Topology(ctx, true); stale != nil || !errors.Is(err, ErrFenced) {
		t.Fatalf("fallback admitted the retired actor: %v", err)
	}
	if _, err := writer.Commit(ctx, observed.Records[1:2], now, time.Second); !errors.Is(err, ErrFenced) {
		t.Fatalf("previous MotionWriter survived source incarnation change: %v", err)
	}
	next, _, _ := assertStickyMotionDeltaSample(t, w, memberIdentity(restarted), true, count)
	if !slices.Equal(next.Indexed, latest.Indexed) {
		t.Fatal("the accepted full fallback did not become the new baseline")
	}
}
