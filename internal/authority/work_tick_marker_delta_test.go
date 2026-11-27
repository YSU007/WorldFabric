package authority

import (
	"context"
	"errors"
	"slices"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type deltaTickReads struct {
	*fusedTickReads
	deltaCalls     int
	deltaErr       error
	omitRecord     string
	afterDelta     func()
	changeRevision func(int64) int64
}

func (k *deltaTickReads) ListChangesWithExact(ctx context.Context, prefix string, after int64, limit int, keys []string) ([]authoritykv.Value, []authoritykv.Value, int64, int64, error) {
	k.deltaCalls++
	if k.deltaErr != nil {
		return nil, nil, 0, 0, k.deltaErr
	}
	markers, exact, revision, total, err := k.Memory.ListChangesWithExact(ctx, prefix, after, limit, keys)
	if k.omitRecord != "" {
		exact = slices.DeleteFunc(exact, func(row authoritykv.Value) bool { return row.Key == k.omitRecord })
	}
	if k.changeRevision != nil {
		revision = k.changeRevision(revision)
	}
	if k.afterDelta != nil {
		k.afterDelta()
	}
	return markers, exact, revision, total, err
}

func deltaTickFixture(t *testing.T) (*Store, *WorkIndex, mesh.Identity, *deltaTickReads, Record, Record) {
	t.Helper()
	s, index, actor, base, cold, hot := fusedTickFixture(t)
	kv := &deltaTickReads{fusedTickReads: base}
	s.kv = kv
	sample, proof, stats, err := index.ListForFusedMarkerDeltaTick(context.Background(), actor, true)
	if err != nil || len(sample.Records) != 2 || proof == nil || stats.DeltaAttempted {
		t.Fatalf("seed delta cache via full fused read: %+v %v", stats, err)
	}
	kv.fused, kv.exact, kv.point = nil, nil, 0
	return s, index, actor, kv, cold, hot
}

func TestFusedMarkerDeltaUsesCurrentMotionAndImmutableMarkers(t *testing.T) {
	ctx := context.Background()
	s, index, actor, kv, cold, hot := deltaTickFixture(t)
	state := hot.State
	if err := state.ApplyKinematics(entity.Command{Target: hot.State.ID, Kind: entity.Move, Vector: foundation.Vec2{X: 5}}); err != nil {
		t.Fatal(err)
	}
	next, err := s.Commit(ctx, actor, hot, Update{State: state})
	if err != nil {
		t.Fatal(err)
	}
	kv.exact, kv.point = nil, 0
	work, proof, stats, err := index.ListForFusedMarkerDeltaTick(ctx, actor, true)
	if err != nil || proof == nil || !stats.DeltaAttempted || !stats.DeltaProved || stats.DeltaFallback ||
		stats.DeltaRows != 0 || !stats.FusionUsed || kv.deltaCalls != 1 || len(kv.fused)+len(kv.exact)+kv.point != 0 ||
		!slices.Equal(work.Indexed, []foundation.EntityID{cold.State.ID, hot.State.ID}) {
		t.Fatalf("did not use one filtered read for unchanged membership: %+v %v", stats, err)
	}
	latest := work.Records[1]
	if latest.tickBase == nil || latest.Revision != next.Revision || latest.Authority != next.Authority ||
		latest.Fencing != next.Fencing || latest.State.Position != state.Position || work.Revision < latest.Revision {
		t.Fatalf("delta did not preserve current motion provenance: %+v", latest)
	}
	top, writer, err := proof.Topology(ctx, true)
	if err != nil || writer == nil || top.Revision > work.Revision {
		t.Fatalf("delta lost topology proof: %+v %v", top, err)
	}
	work.Records[0].State.Components["private"].Data[0] = 9
	again, _, _, err := index.ListForFusedMarkerDeltaTick(ctx, actor, true)
	if err != nil || again.Records[0].State.Components["private"].Data[0] != 7 {
		t.Fatalf("returned cold record aliased cached state: %v", err)
	}
}

func TestFusedMarkerDeltaBalancedReplacementRefreshesMembershipAndControls(t *testing.T) {
	ctx := context.Background()
	s, index, actor, kv, cold, hot := deltaTickFixture(t)
	_, err := s.Commit(ctx, actor, cold, Update{State: cold.State, Deleted: true})
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := s.Create(ctx, actor, entity.Spec{Kind: "replacement"})
	if err != nil {
		t.Fatal(err)
	}
	kv.afterDelta = func() {
		value, found, err := kv.Memory.Get(ctx, s.topologyKey())
		if err != nil || !found {
			t.Fatalf("could not capture topology: %t %v", found, err)
		}
		if ok, err := kv.Memory.Transact(ctx, nil, []authoritykv.Write{{Key: value.Key, Data: value.Data}}); err != nil || !ok {
			t.Fatalf("could not advance topology: %t %v", ok, err)
		}
	}
	kv.exact = nil
	work, proof, stats, err := index.ListForFusedMarkerDeltaTick(ctx, actor, true)
	if err != nil || proof == nil || stats.DeltaProved || !stats.DeltaFallback || stats.DeltaRows != 1 ||
		len(kv.fused) != 1 || !stats.FusionMiss || len(kv.exact) != 1 ||
		!slices.Equal(work.Indexed, []foundation.EntityID{hot.State.ID, replacement.State.ID}) {
		t.Fatalf("equal count allowed a stale marker or unfenced refresh: %+v %v", stats, err)
	}
	top, _, err := proof.Topology(ctx, true)
	live, _, lookupErr := kv.Memory.Get(ctx, s.topologyKey())
	if err != nil || lookupErr != nil || top.Revision != live.Revision || work.Revision < live.Revision {
		t.Fatalf("refresh carried delta proof across a topology write: %+v, work at %d: %v", top, work.Revision, err)
	}
}

func TestFusedMarkerDeltaRejectsMissingCanonicalAtMarkerRevision(t *testing.T) {
	ctx := context.Background()
	s, index, actor, kv, _, hot := deltaTickFixture(t)
	kv.omitRecord = s.recordKey(hot.State.ID)
	prior := index.cached.Load()
	_, proof, stats, err := index.ListForFusedMarkerDeltaTick(ctx, actor, true)
	if !errors.Is(err, ErrWorkIndexSchema) || !stats.DeltaProved || stats.FusionUsed || proof != nil ||
		index.cached.Load() != prior || len(kv.fused)+len(kv.exact) != 0 {
		t.Fatalf("missing canonical weakened marker validation or advanced cache: %+v %v", stats, err)
	}
}

func TestFusedMarkerDeltaProvesMembershipButRefreshesFencesOnNewHotRow(t *testing.T) {
	ctx := context.Background()
	s, index, actor, kv, cold, hot := deltaTickFixture(t)
	state := cold.State
	if err := state.ApplyKinematics(entity.Command{
		Target: cold.State.ID, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 1},
	}); err != nil {
		t.Fatal(err)
	}
	next, err := s.Commit(ctx, actor, cold, Update{State: state})
	if err != nil {
		t.Fatal(err)
	}
	kv.afterDelta = func() {
		value, found, err := kv.Memory.Get(ctx, s.topologyKey())
		if err != nil || !found {
			t.Fatalf("could not capture topology: %t %v", found, err)
		}
		if ok, err := kv.Memory.Transact(ctx, nil, []authoritykv.Write{{Key: value.Key, Data: value.Data}}); err != nil || !ok {
			t.Fatalf("could not advance topology: %t %v", ok, err)
		}
	}
	kv.exact = nil
	work, proof, stats, err := index.ListForFusedMarkerDeltaTick(ctx, actor, true)
	if err != nil || proof == nil || !stats.DeltaProved || stats.DeltaFallback || stats.DeltaRows != 1 ||
		!stats.FusionMiss || stats.FusionUsed || len(kv.fused) != 0 || len(kv.exact) != 1 ||
		!slices.Equal(kv.exact[0], []string{s.recordKey(cold.State.ID), s.recordKey(hot.State.ID), s.memberKey(actor.Node), s.topologyKey()}) ||
		work.Records[0].Revision != next.Revision || work.Records[0].tickBase == nil {
		t.Fatalf("a newly active row did not trigger current canonical reads: %+v %v", stats, err)
	}
	top, _, err := proof.Topology(ctx, true)
	if err != nil || top.Revision <= work.Revision {
		t.Fatalf("used old control proof after canonical coverage miss: %+v %v", top, err)
	}
}

func TestFusedMarkerDeltaFallBackOnlyForKnownLimits(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		err                 error
		fullFused, ordinary bool
	}{
		{err: authoritykv.ErrReadLimit, ordinary: true},
		{err: authoritykv.ErrTransactionLimit, ordinary: true},
		{err: authoritykv.ErrSnapshotCompacted, fullFused: true},
		{err: authoritykv.ErrUnavailable},
		{err: context.Canceled},
	} {
		t.Run(tc.err.Error(), func(t *testing.T) {
			_, index, actor, kv, _, _ := deltaTickFixture(t)
			kv.deltaErr = tc.err
			prior := index.cached.Load()
			work, proof, stats, err := index.ListForFusedMarkerDeltaTick(ctx, actor, true)
			if tc.fullFused || tc.ordinary {
				if err != nil || len(work.Indexed) != 2 || proof == nil || !stats.DeltaFallback ||
					stats.DeltaProved || stats.FusionUsed != tc.fullFused ||
					(len(kv.fused) == 1) != tc.fullFused || (len(kv.exact) == 1) != tc.ordinary {
					t.Fatalf("known delta limit did not use the expected fallback: %+v %v", stats, err)
				}
			} else if !errors.Is(err, tc.err) || stats.DeltaFallback || proof != nil ||
				index.cached.Load() != prior || len(kv.fused)+len(kv.exact) != 0 {
				t.Fatalf("failed delta read silently fell through: %+v %v", stats, err)
			}
		})
	}
}

func TestFusedMarkerDeltaRejectsRevisionRegression(t *testing.T) {
	_, index, actor, kv, _, _ := deltaTickFixture(t)
	prior := index.cached.Load()
	kv.changeRevision = func(int64) int64 { return prior.revision - 1 }
	_, proof, stats, err := index.ListForFusedMarkerDeltaTick(context.Background(), actor, true)
	if !errors.Is(err, ErrWorkIndexSchema) || proof != nil || stats.DeltaFallback ||
		index.cached.Load() != prior || len(kv.fused)+len(kv.exact) != 0 {
		t.Fatalf("accepted a regressed delta revision: %+v %v", stats, err)
	}
}
