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

type fusedTickReads struct {
	*recordedTickWorkReads
	fused     [][]string
	limit     error
	afterRead func()
	omit      string
}

func (k *fusedTickReads) ListWithExact(ctx context.Context, prefix string, limit int, keys []string) ([]authoritykv.Value, []authoritykv.Value, int64, error) {
	k.fused = append(k.fused, slices.Clone(keys))
	if k.limit != nil {
		return nil, nil, 0, k.limit
	}
	markers, records, revision, err := k.Memory.ListWithExact(ctx, prefix, limit, keys)
	if k.omit != "" {
		records = slices.DeleteFunc(records, func(value authoritykv.Value) bool { return value.Key == k.omit })
	}
	if k.afterRead != nil {
		after := k.afterRead
		k.afterRead = nil
		after()
	}
	return markers, records, revision, err
}

func fusedTickFixture(t *testing.T) (*Store, *WorkIndex, mesh.Identity, *fusedTickReads, Record, Record) {
	t.Helper()
	s, index, actor, ordinary := tickWorkFixture(t, true)
	kv := &fusedTickReads{recordedTickWorkReads: ordinary}
	s.kv = kv
	ctx := context.Background()
	cold, err := s.Create(ctx, actor, entity.Spec{
		Kind: "cold", Components: map[string]entity.Component{"private": {Data: []byte{7}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	hot, err := s.Create(ctx, actor, entity.Spec{Kind: "hot", Velocity: foundation.Vec2{X: 1}})
	if err != nil {
		t.Fatal(err)
	}
	work, _, stats, err := index.ListForFusedTick(ctx, actor, true)
	if err != nil || len(work.Records) != 2 || stats.FusionAttempted || stats.CanonicalRequests != 1 {
		t.Fatalf("initial sample must use the original path: %+v, %v", stats, err)
	}
	work.Records[0].State.Components["private"].Data[0] = 9
	kv.exact, kv.point = nil, 0
	return s, index, actor, kv, cold, hot
}

func TestFusedWorkTickUsesLatestSampleAndColdProof(t *testing.T) {
	ctx := context.Background()
	s, index, actor, kv, cold, hot := fusedTickFixture(t)
	start := hot.State
	if err := start.ApplyKinematics(entity.Command{Target: hot.State.ID, Kind: entity.Move, Vector: foundation.Vec2{X: 5}}); err != nil {
		t.Fatal(err)
	}
	next, err := s.Commit(ctx, actor, hot, Update{State: start})
	if err != nil {
		t.Fatal(err)
	}
	kv.exact, kv.point = nil, 0
	work, proof, stats, err := index.ListForFusedTick(ctx, actor, true)
	if err != nil || !stats.FusionAttempted || !stats.FusionUsed || stats.FusionMiss || stats.FusionLimited ||
		stats.CanonicalRequests != 0 || len(kv.fused) != 1 || len(kv.exact) != 0 || kv.point != 0 ||
		proof == nil || !slices.Equal(work.Indexed, []foundation.EntityID{cold.State.ID, hot.State.ID}) {
		t.Fatalf("fused snapshot did not cover exact state: %+v, %v", stats, err)
	}
	if !slices.Equal(kv.fused[0], []string{s.recordKey(hot.Authority.Entity), s.memberKey(actor.Node), s.topologyKey()}) ||
		work.Records[1].Revision != next.Revision || work.Records[1].State.Position != start.Position ||
		work.Records[0].State.Components["private"].Data[0] != 7 {
		t.Fatal("fused snapshot reused an older hot row or shared mutable cold state")
	}
	if top, writer, err := proof.Topology(ctx, true); err != nil || top.Revision > work.Revision || writer == nil || kv.point != 0 {
		t.Fatalf("fused snapshot lost self-contained topology and member proof: %+v, %v", top, err)
	}
}

func TestFusedWorkTickMissDiscardsEarlierFences(t *testing.T) {
	ctx := context.Background()
	s, index, actor, kv, cold, hot := fusedTickFixture(t)
	state := cold.State
	if err := state.ApplyKinematics(entity.Command{
		Target: cold.State.ID, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 1},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(ctx, actor, cold, Update{State: state}); err != nil {
		t.Fatal(err)
	}
	old, found, err := kv.Memory.Get(ctx, s.topologyKey())
	if err != nil || !found {
		t.Fatal(found, err)
	}
	kv.afterRead = func() {
		if ok, err := kv.Memory.Transact(ctx, nil, []authoritykv.Write{{Key: s.topologyKey(), Data: old.Data}}); err != nil || !ok {
			t.Fatal(ok, err)
		}
	}
	kv.exact, kv.point = nil, 0
	work, proof, stats, err := index.ListForFusedTick(ctx, actor, true)
	if err != nil || proof == nil || !stats.FusionAttempted || !stats.FusionMiss || stats.FusionUsed ||
		len(work.Records) != 2 || len(kv.exact) != 1 || stats.CanonicalRequests != 1 ||
		!slices.Equal(kv.exact[0], []string{s.recordKey(cold.State.ID), s.recordKey(hot.State.ID), s.memberKey(actor.Node), s.topologyKey()}) {
		t.Fatalf("coverage miss did not refresh every required key and both controls: %+v, %v", stats, err)
	}
	top, _, err := proof.Topology(ctx, true)
	if err != nil || top.Revision <= work.Revision || top.Revision <= old.Revision {
		t.Fatalf("coverage miss reused an earlier topology proof: %+v, sample at %d, error %v", top, work.Revision, err)
	}
}

func TestFusedWorkTickOnlyFallsBackForKnownLimits(t *testing.T) {
	ctx := context.Background()
	for _, limit := range []error{authoritykv.ErrReadLimit, authoritykv.ErrTransactionLimit, authoritykv.ErrUnavailable} {
		t.Run(limit.Error(), func(t *testing.T) {
			_, index, actor, kv, _, _ := fusedTickFixture(t)
			kv.limit = limit
			work, _, stats, err := index.ListForFusedTick(ctx, actor, true)
			if limit == authoritykv.ErrUnavailable {
				if !errors.Is(err, limit) || stats.FusionLimited || len(kv.exact) != 0 {
					t.Fatalf("unavailable fused read fell through: %+v, %v", stats, err)
				}
			} else if err != nil || !stats.FusionAttempted || !stats.FusionLimited || stats.FusionUsed ||
				len(kv.exact) != 1 || len(work.Records) != 2 {
				t.Fatalf("known fused limit omitted a complete legacy sample: %+v, %v", stats, err)
			}
		})
	}
}

func TestFusedWorkTickRejectsMissingCanonicalAtMarkerRevision(t *testing.T) {
	ctx := context.Background()
	s, index, actor, kv, _, hot := fusedTickFixture(t)
	kv.omit = s.recordKey(hot.State.ID)
	work, proof, stats, err := index.ListForFusedTick(ctx, actor, true)
	if !errors.Is(err, ErrWorkIndexSchema) || stats.FusionUsed || proof != nil || len(work.Indexed) != 0 || len(kv.exact) != 0 {
		t.Fatalf("a marker with known absent canonical state was accepted or refreshed: %+v, %v", stats, err)
	}
}
