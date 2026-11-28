package authority

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type motionMarkerBackend struct {
	*stickyDeltaTestBackend
	plainReads int
	exactKeys  [][]string
	override   func(int, *authoritykv.IdentifiedSnapshot)
}

func newMotionMarkerBackend() *motionMarkerBackend {
	return &motionMarkerBackend{stickyDeltaTestBackend: &stickyDeltaTestBackend{Memory: authoritykv.NewMemory()}}
}

func (b *motionMarkerBackend) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	b.plainReads++
	return b.Memory.GetMany(ctx, keys)
}

func (b *motionMarkerBackend) GetManyWithIdentity(ctx context.Context, keys []string) (authoritykv.IdentifiedSnapshot, error) {
	b.exactKeys = append(b.exactKeys, slices.Clone(keys))
	snapshot, err := b.stickyDeltaTestBackend.GetManyWithIdentity(ctx, keys)
	if err == nil && b.override != nil {
		b.override(len(b.exactKeys), &snapshot)
	}
	return snapshot, err
}

func compactMarkerFixture(t *testing.T, backend authoritykv.Store) (*Store, *WorkIndex, mesh.Identity, mesh.Identity) {
	t.Helper()
	ctx := context.Background()
	store, err := OpenStickyMotionPageTopology(ctx, backend, "compact-marker-work", stickyBoundaryShape())
	if err != nil {
		t.Fatal(err)
	}
	work, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	west, east := testMember("one", "west", "compact-marker-west"), testMember("two", "east", "compact-marker-east")
	for _, member := range []mesh.Member{west, east} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	return store, work, memberIdentity(west), memberIdentity(east)
}

func compactMarkerReady(t *testing.T, store *Store, source, target mesh.Identity, row Record) Record {
	t.Helper()
	move := Migration{ID: OffloadMigrationID("compact-markers"), Target: target, TargetCell: "east",
		Destination: row.State, GeometryVersion: 1}
	if _, err := store.Begin(context.Background(), source, row, move); err != nil {
		t.Fatal(err)
	}
	for _, stage := range []Stage{Frozen, Transferring} {
		advance(t, store, source, row.Authority.Entity, move.ID, stage)
	}
	return advance(t, store, target, row.Authority.Entity, move.ID, TargetReady)
}

func TestCompactMarkerDeltaProvesSmallInventoryAndDepartures(t *testing.T) {
	ctx := context.Background()
	backend := newMotionMarkerBackend()
	store, work, source, target := compactMarkerFixture(t, backend)
	first := createMover(t, store, source, 2)
	second := createMover(t, store, source, 8)
	plainBefore := backend.plainReads
	sampled, proof, stats, err := work.ListForStickyMotionMarkerDelta(ctx, source)
	if err != nil || proof == nil || !slices.Equal(sampled.Indexed, []foundation.EntityID{first.Authority.Entity, second.Authority.Entity}) ||
		stats.FullMarkerRows != 2 || stats.FusionAttempted || stats.MarkerDeltaAttempts != 0 ||
		backend.fullReads != 1 || backend.exactReads != 1 || backend.plainReads != plainBefore {
		t.Fatalf("initial compact inventory did not use identified physical rows: %+v %+v %v", sampled, stats, err)
	}
	if got := sampled.Records[0].tickBase; got == nil || got.physicalBase.Revision != first.Revision ||
		got.compactPage.check.Key != store.motionPages.pageKey(source.Node, first.Authority.Entity) {
		t.Fatalf("sample lost typed CAS provenance: %+v", got)
	}
	_, writer, err := proof.Topology(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	committed, err := writer.Commit(ctx, sampled.Records, time.Now(), time.Second)
	if err != nil || len(committed) != 2 || committed[0].State.Position.X != 3 {
		t.Fatalf("commit identified compact rows: %+v %v", committed, err)
	}
	stable, _, stats, err := work.ListForStickyMotionMarkerDelta(ctx, source)
	if err != nil || stats.MarkerDeltaProofs != 1 || stats.FullMarkerRows != 0 || stats.FusionAttempted ||
		len(stable.Records) != 2 || stable.Records[0].State.Position.X != 3 {
		t.Fatalf("small delta lost current compact overlay: %+v %+v %v", stable, stats, err)
	}
	ready := compactMarkerReady(t, store, source, target, stable.Records[0])
	moved := advance(t, store, source, ready.Authority.Entity, ready.Migration.ID, Committed)
	work.NoteStickyMotionMarkerDeparture(source.Node, moved)
	departed, _, stats, err := work.ListForStickyMotionMarkerDelta(ctx, source)
	if err != nil || stats.MarkerDepartureChecks != 1 || stats.MarkerDeparturesProvedAbsent != 1 ||
		stats.MarkerDeltaProofs != 1 || stats.FullMarkerRows != 0 || !slices.Equal(departed.Indexed, []foundation.EntityID{second.Authority.Entity}) {
		t.Fatalf("source departure was not proved in the delta: %+v %+v %v", departed, stats, err)
	}
	if _, err := store.Commit(ctx, source, departed.Records[0], Update{State: departed.Records[0].State, Deleted: true}); err != nil {
		t.Fatal(err)
	}
	replacement := createMover(t, store, source, 4)
	changed, _, stats, err := work.ListForStickyMotionMarkerDelta(ctx, source)
	if err != nil || stats.MarkerDeltaFallbacks != 1 || stats.FullMarkerRows != 1 ||
		!slices.Equal(changed.Indexed, []foundation.EntityID{replacement.Authority.Entity}) {
		t.Fatalf("equal-count membership replacement was not detected: %+v %+v %v", changed, stats, err)
	}
}

func TestCompactMarkerDeltaProvesEveryFallbackRead(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name  string
		read  int
		other bool
	}{
		{"predicted page revision", 1, false},
		{"discovered owner revision", 2, false},
		{"discovered owner cluster", 2, true},
		{"joined base and page cluster", 3, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := newMotionMarkerBackend()
			store, work, source, target := compactMarkerFixture(t, backend)
			subject := createMover(t, store, source, 3)
			_, olderProof, _, err := work.ListForStickyMotionMarkerDelta(ctx, source)
			if err != nil || olderProof == nil {
				t.Fatalf("seed source lineage: %v", err)
			}
			ready := compactMarkerReady(t, store, source, target, subject)
			firstExact, plainBefore := len(backend.exactKeys), backend.plainReads
			backend.override = func(n int, snapshot *authoritykv.IdentifiedSnapshot) {
				if n-firstExact != tc.read {
					return
				}
				if tc.other {
					snapshot.ClusterID++
				} else {
					snapshot.Revision = ready.Revision - 1
				}
			}
			sample, proof, _, err := work.ListForStickyMotionMarkerDelta(ctx, target)
			if !errors.Is(err, ErrWorkIndexSchema) || errors.Is(err, authoritykv.ErrClusterChanged) != tc.other ||
				len(sample.Indexed) != 0 || proof != nil || backend.plainReads != plainBefore || len(backend.exactKeys)-firstExact != tc.read {
				t.Fatalf("unproved read advanced target sample: %+v after %d exact reads, err=%v", sample, len(backend.exactKeys)-firstExact, err)
			}
			final := backend.exactKeys[len(backend.exactKeys)-1]
			if tc.read == 3 && (!slices.Contains(final, store.motionPages.pageKey(source.Node, subject.Authority.Entity)) ||
				slices.Contains(final, store.motionPages.pageKey(target.Node, subject.Authority.Entity))) {
				t.Fatalf("fallback did not bind to the revealed canonical source: %v", final)
			}
			if tc.other {
				_, writer, err := olderProof.Topology(ctx, true)
				if writer != nil || !errors.Is(err, authoritykv.ErrClusterChanged) {
					t.Fatalf("mixed-cluster proof did not invalidate old topology proof: %v", err)
				}
			} else {
				backend.override = nil
				got, proof, _, err := work.ListForStickyMotionMarkerDelta(ctx, target)
				if err != nil || len(got.Records) != 1 || got.Records[0].Authority.Node != source.Node || proof == nil {
					t.Fatalf("identified fallback could not retry on a current revision: %+v %v", got, err)
				}
			}
		})
	}
}

func TestCompactMarkerWriterFallbackCannotIgnoreLineage(t *testing.T) {
	ctx := context.Background()
	backend := newMotionMarkerBackend()
	store, work, source, _ := compactMarkerFixture(t, backend)
	before := createMover(t, store, source, 2)
	_, proof, _, err := work.ListForStickyMotionMarkerDelta(ctx, source)
	if err != nil || proof == nil {
		t.Fatalf("seed lineage: %v", err)
	}
	_, writer, err := proof.Topology(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	plain, err := store.ListTick(ctx)
	if err != nil || len(plain) != 1 || plain[0].tickBase == nil || plain[0].tickBase.physicalBase.Key != "" {
		t.Fatalf("fixture did not require a fresh writer snapshot: %+v %v", plain, err)
	}
	plainBefore, exactBefore := backend.plainReads, backend.exactReads
	backend.override = func(_ int, snapshot *authoritykv.IdentifiedSnapshot) { snapshot.ClusterID++ }
	if _, err := writer.Commit(ctx, plain, time.Now(), time.Second); !errors.Is(err, authoritykv.ErrClusterChanged) ||
		backend.plainReads != plainBefore || backend.exactReads != exactBefore+1 {
		t.Fatalf("writer reread evaded sticky lineage: %v", err)
	}
	if found := storedRecord(t, store, before.Authority.Entity); found.Revision != before.Revision || found.State.Position != before.State.Position {
		t.Fatalf("foreign proof changed durable state: %+v", found)
	}
}

func TestCompactMarkerDeltaRejectsUnidentifiedBackend(t *testing.T) {
	_, work, source, _ := compactMarkerFixture(t, authoritykv.NewMemory())
	if _, _, _, err := work.ListForStickyMotionMarkerDelta(context.Background(), source); !errors.Is(err, ErrWorkIndexBackend) {
		t.Fatal(fmt.Errorf("compact marker delta admitted without identified storage: %w", err))
	}
}
