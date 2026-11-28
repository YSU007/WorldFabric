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

type markerPrefetchWitness struct {
	*stickyDeltaTestBackend
	omit       string
	deltaKeys  []string
	exactKeys  [][]string
	afterDelta func()
}

func (w *markerPrefetchWitness) ListPrefixChanges(ctx context.Context, prefix string, after int64, limit int, keys []string) (authoritykv.PrefixChangesSnapshot, error) {
	w.deltaKeys = slices.Clone(keys)
	snapshot, err := w.stickyDeltaTestBackend.ListPrefixChanges(ctx, prefix, after, limit, keys)
	if w.omit != "" {
		snapshot.Exact = slices.DeleteFunc(snapshot.Exact, func(row authoritykv.Value) bool { return row.Key == w.omit })
	}
	if w.afterDelta != nil {
		after := w.afterDelta
		w.afterDelta = nil
		after()
	}
	return snapshot, err
}

func (w *markerPrefetchWitness) GetManyWithIdentity(ctx context.Context, keys []string) (authoritykv.IdentifiedSnapshot, error) {
	w.exactKeys = append(w.exactKeys, slices.Clone(keys))
	return w.stickyDeltaTestBackend.GetManyWithIdentity(ctx, keys)
}

func markerPrefetchTestFixture(t *testing.T) (*Store, *WorkIndex, mesh.Identity, *markerPrefetchWitness) {
	t.Helper()
	backend := &markerPrefetchWitness{stickyDeltaTestBackend: &stickyDeltaTestBackend{Memory: authoritykv.NewMemory()}}
	s, w, west, _ := stickyMotionDeltaFixture(t, backend, 143)
	return s, w, west, backend
}

func TestStickyMotionMarkerPrefetchReducesExactRequests(t *testing.T) {
	ctx := context.Background()
	s, w, west, backend := markerPrefetchTestFixture(t)
	start, _, _ := assertStickyMotionDeltaSample(t, w, west, false, 143)
	baseline, _, control := assertStickyMotionDeltaSample(t, w, west, true, 143)
	if control.CanonicalRequests != 2 || control.MarkerPrefetchAttempts != 0 {
		t.Fatalf("unexpected guarded-delta control: %+v", control)
	}
	backend.exactKeys = nil
	prefetched, proof, treatment, err := w.ListForStickyMotionMarkerDeltaWithPrefetch(ctx, west, true)
	if err != nil || proof == nil || treatment.MarkerDeltaProofs != 1 || treatment.MarkerPrefetchAttempts != 1 ||
		treatment.MarkerPrefetchRequested != 64 || treatment.MarkerPrefetchReused != 64 || treatment.CanonicalRequests != 1 ||
		!slices.Equal(prefetched.Indexed, start.Indexed) || len(backend.deltaKeys) != 66 ||
		len(backend.exactKeys) != 1 || len(backend.exactKeys[0]) != 81 {
		t.Fatalf("accepted prefetch did not remove exactly one canonical request: %+v %v", treatment, err)
	}
	controls := []string{s.memberKey(west.Node), s.topologyKey()}
	if !slices.Equal(backend.deltaKeys[:2], controls) || !slices.Equal(backend.exactKeys[0][79:], controls) {
		t.Fatalf("fresh final controls were not captured: %v", backend.exactKeys[0])
	}
	for i, record := range prefetched.Records {
		if record.Authority != baseline.Records[i].Authority || record.Revision != baseline.Records[i].Revision ||
			record.State.Position != baseline.Records[i].State.Position || record.tickBase == nil {
			t.Fatalf("canonical record %d differed between control and prefetch", record.Authority.Entity)
		}
	}

	// A missing optional exact row is read through the ordinary path.
	backend.omit = s.recordKey(baseline.Indexed[0])
	backend.exactKeys = nil
	got, _, partial, err := w.ListForStickyMotionMarkerDeltaWithPrefetch(ctx, west, true)
	if err != nil || partial.MarkerPrefetchReused != 63 || partial.CanonicalRequests != 1 ||
		len(backend.exactKeys) != 1 || !slices.Contains(backend.exactKeys[0], backend.omit) || len(got.Records) != 143 {
		t.Fatalf("absent optional exact row did not fall back: %+v %v", partial, err)
	}
	backend.minimum = start.Revision
	got, _, limited, err := w.ListForStickyMotionMarkerDeltaWithPrefetch(ctx, west, true)
	if err != nil || limited.MarkerDeltaFallbacks != 1 || limited.MarkerPrefetchAttempts != 1 || limited.MarkerPrefetchReused != 0 ||
		limited.FullMarkerRows != 143 || limited.CanonicalRequests != 2 || len(got.Records) != 143 {
		t.Fatalf("limited combined response was partially admitted: %+v %v", limited, err)
	}
}

func TestStickyMotionMarkerPrefetchComparesCurrentFences(t *testing.T) {
	ctx := context.Background()
	s, w, west, backend := markerPrefetchTestFixture(t)
	initial, _, _ := assertStickyMotionDeltaSample(t, w, west, false, 143)
	first := initial.Records[0]
	backend.afterDelta = func() {
		if _, err := s.Commit(ctx, west, first, Update{State: moving(first.State, 8)}); err != nil {
			t.Fatal(err)
		}
	}
	prefetched, proof, stats, err := w.ListForStickyMotionMarkerDeltaWithPrefetch(ctx, west, true)
	if err != nil || stats.MarkerPrefetchReused != 64 || prefetched.Records[0].Revision != first.Revision {
		t.Fatalf("fixture did not retain the pinned row at R: %+v %v", stats, err)
	}
	top, writer, err := proof.Topology(ctx, true)
	if err != nil || top.Revision == 0 || writer == nil {
		t.Fatalf("fresh topology did not produce writer: %v", err)
	}
	if _, err := writer.Commit(ctx, prefetched.Records[:1], time.Unix(6_000, 0), time.Second); !errors.Is(err, ErrConflict) {
		t.Fatalf("prefetched canonical revision crossed a concurrent write: %v", err)
	}

	backend.afterDelta = func() {
		if err := s.Attach(ctx, testMember("one", "west", "second")); err != nil {
			t.Fatal(err)
		}
	}
	_, proof, stats, err = w.ListForStickyMotionMarkerDeltaWithPrefetch(ctx, west, true)
	if err != nil || stats.MarkerPrefetchReused != 64 || proof == nil {
		t.Fatalf("fixture did not preserve the marker snapshot before restart: %+v %v", stats, err)
	}
	if _, writer, err := proof.Topology(ctx, true); writer != nil || !errors.Is(err, ErrFenced) {
		t.Fatalf("ownership controls from the prefetch transaction replaced the final read: %v", err)
	}

	backend.exactOverride = &authoritykv.IdentifiedSnapshot{ClusterID: testStickyCluster + 1, Revision: initial.Revision + 50}
	got, proof, _, err := w.ListForStickyMotionMarkerDeltaWithPrefetch(ctx, west, true)
	if got.Revision != 0 || proof != nil || !errors.Is(err, authoritykv.ErrClusterChanged) {
		t.Fatalf("mixed-cluster exact remainder published prefetched rows: %+v %v", got, err)
	}
}

func TestStickyMotionMarkerPrefetchKeepsUnidentifiedBackendOnNormalPath(t *testing.T) {
	ctx := context.Background()
	_, w, west, _ := stickyMotionDeltaFixture(t, authoritykv.NewMemory(), 143)
	for range 2 {
		rows, _, stats, err := w.ListForStickyMotionMarkerDeltaWithPrefetch(ctx, west, true)
		if err != nil || len(rows.Records) != 143 || stats.MarkerPrefetchAttempts != 0 || stats.CanonicalRequests != 2 {
			t.Fatalf("unidentified backend used a late proof: %+v %v", stats, err)
		}
	}
}

func TestNativeStickyMotionMarkerPrefetchDiscardsAllRowsOnOffload(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_ETCD")
	if endpoint == "" {
		t.Skip("requires native etcd")
	}
	ctx := context.Background()
	backend, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	s, w, west, east := stickyMotionDeltaFixture(t, backend, 143)
	assertStickyMotionDeltaSample(t, w, west, false, 143)
	initial, proof, stats, err := w.ListForStickyMotionMarkerDeltaWithPrefetch(ctx, west, true)
	if err != nil || stats.CanonicalRequests != 1 || stats.MarkerPrefetchReused != 64 || len(initial.Records) != 143 || proof == nil {
		t.Fatalf("native prefetch did not remove one canonical read: %+v %v", stats, err)
	}
	top, writer, err := proof.Topology(ctx, true)
	if err != nil || writer == nil {
		t.Fatalf("native prefetch failed final topology: %v", err)
	}
	moved, err := writer.Commit(ctx, initial.Records[:1], time.Unix(6_000, 0), time.Second)
	if err != nil || len(moved) != 1 || moved[0].State.Position.X != 10 || moved[0].Authority != initial.Records[0].Authority {
		t.Fatalf("prefetched native record could not move under current fences: %+v %v", moved, err)
	}
	offload := Migration{ID: OffloadMigrationID("prefetch-offload"), Target: east, TargetCell: "east",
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
	replacement := createMover(t, s, west, 8)
	got, _, fallback, err := w.ListForStickyMotionMarkerDeltaWithPrefetch(ctx, west, true)
	if err != nil || fallback.MarkerPrefetchAttempts != 1 || fallback.MarkerPrefetchReused != 0 || fallback.MarkerDeltaFallbacks != 1 ||
		fallback.CanonicalRequests != 2 || len(got.Records) != 143 || slices.Contains(got.Indexed, record.Authority.Entity) ||
		!slices.Contains(got.Indexed, replacement.Authority.Entity) {
		t.Fatalf("failed union reused optional exact rows during offload: %+v %v", fallback, err)
	}
}
