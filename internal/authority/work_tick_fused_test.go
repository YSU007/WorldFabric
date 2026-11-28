package authority

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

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

type wideFusedTickReads struct {
	*recordedTickWorkReads
	requested []string
	rejection error
}

func (k *wideFusedTickReads) FusedReadBudget() int { return authoritykv.MaxFusedReadBudget }

func (k *wideFusedTickReads) ListWithExact(ctx context.Context, prefix string, _ int, keys []string) ([]authoritykv.Value, []authoritykv.Value, int64, error) {
	k.requested = slices.Clone(keys)
	if k.rejection != nil {
		return nil, nil, 0, k.rejection
	}
	// This test fixture stays immutable during this read.
	markers, revision, err := k.Memory.ListRevision(ctx, prefix)
	if err != nil {
		return nil, nil, 0, err
	}
	var records []authoritykv.Value
	for batch := range slices.Chunk(keys, authoritykv.MaxReadBatch) {
		rows, err := k.Memory.GetMany(ctx, batch)
		if err != nil {
			return nil, nil, 0, err
		}
		records = append(records, rows...)
	}
	return markers, records, revision, nil
}

func TestFusedWorkTickUsesConfiguredWidthAndFallsBackOnServerLimit(t *testing.T) {
	ctx := context.Background()
	s, index, actor, base := tickWorkFixture(t, true)
	kv := &wideFusedTickReads{recordedTickWorkReads: base}
	s.kv = kv
	count := maxFusedWorkHot + 5
	seedTickWork(t, s, actor, count)
	if _, _, _, err := index.ListForFusedTick(ctx, actor, true); err != nil {
		t.Fatal(err)
	}
	base.exact = nil
	work, proof, stats, err := index.ListForFusedTick(ctx, actor, true)
	if err != nil || proof == nil || len(work.Records) != count || !stats.FusionUsed ||
		stats.CanonicalRequests != 0 || len(base.exact) != 0 || len(kv.requested) != count+2 ||
		!slices.Equal(kv.requested[count:], []string{s.memberKey(actor.Node), s.topologyKey()}) {
		t.Fatalf("wide read did not prove all hot rows and fences: rows=%d, stats=%+v, err=%v", len(work.Records), stats, err)
	}
	if topology, writer, err := proof.Topology(ctx, true); err != nil || writer == nil || topology.Revision > work.Revision {
		t.Fatalf("wide read failed to prove a writer at its snapshot: %+v, %v", topology, err)
	}

	kv.rejection = authoritykv.ErrTransactionLimit
	work, proof, stats, err = index.ListForFusedTick(ctx, actor, true)
	if err != nil || proof == nil || len(work.Records) != count || !stats.FusionLimited || stats.FusionUsed ||
		stats.CanonicalRequests != 2 || len(base.exact) != 2 {
		t.Fatalf("lower server cap did not recover through ordinary batches: rows=%d, stats=%+v, err=%v", len(work.Records), stats, err)
	}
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

func TestFusedEventPollKeepsFreshTimersAndMotionPredictions(t *testing.T) {
	ctx, now := context.Background(), time.Unix(10_000, 0).UTC()
	s, index, actor, fused, _, hot := fusedTickFixture(t)
	kv := &revisionHintTestKV{fusedTickReads: fused}
	s.kv = kv
	initial, writer, _ := readRevisionHintTick(t, index, actor)
	moved, err := writer.Commit(ctx, initial.Records[1:], now, time.Second)
	hints := index.motionHints.Load()
	if err != nil || len(moved) != 1 || hints == nil {
		t.Fatalf("seed an acknowledged motion hint: %v", err)
	}
	timer := Timer{ID: "pending", At: now.Add(time.Hour),
		Command: entity.Command{Target: hot.State.ID, Kind: entity.Move, Vector: foundation.Vec2{X: 6}}}
	withTimer, err := s.Commit(ctx, actor, moved[0], Update{State: moved[0].State, Timers: []Timer{timer}})
	if err != nil {
		t.Fatal(err)
	}

	kv.fused, kv.exact, kv.point = nil, nil, 0
	work, proof, stats, err := index.ListForFusedEventPoll(ctx, actor)
	if err != nil || proof == nil || !stats.FusionUsed || stats.RevisionHintAttempted || len(kv.hints) != 0 ||
		len(kv.fused) != 1 || len(kv.exact) != 0 || kv.point != 0 || index.motionHints.Load() != hints ||
		len(work.Records) != 2 {
		t.Fatalf("event poll did not use current fused rows: %+v, %v", stats, err)
	}
	eventRow := work.Records[1]
	if eventRow.Authority.Entity != hot.State.ID || eventRow.Revision != withTimer.Revision ||
		!slices.EqualFunc(eventRow.Timers, []Timer{timer}, equalTimer) ||
		slices.ContainsFunc(work.Records, func(row Record) bool { return row.tickBase != nil }) {
		t.Fatalf("event poll missed timer or attached motion provenance: %+v", eventRow)
	}
	if top, eventWriter, err := proof.Topology(ctx, false); err != nil || top.Revision <= 0 ||
		top.Revision > work.Revision || eventWriter != nil || kv.point != 0 {
		t.Fatalf("event poll lost its read-only topology proof: %+v, %v", top, err)
	}

	position := foundation.Vec2{X: 3}
	state := withTimer.State
	if err := state.ApplyKinematics(entity.Command{Target: hot.State.ID, Kind: entity.Move, Vector: position}); err != nil {
		t.Fatal(err)
	}
	latest, err := s.Commit(ctx, actor, withTimer, Update{State: state, Timers: withTimer.Timers})
	if err != nil {
		t.Fatal(err)
	}
	motion, nextWriter, nextStats := readRevisionHintTick(t, index, actor)
	if !nextStats.FusionUsed || !nextStats.RevisionHintAttempted || nextStats.RevisionHintVerified != 0 ||
		len(kv.hints) != 1 || len(motion.Records) != 2 || motion.Records[1].Revision != latest.Revision ||
		motion.Records[1].State.Position != position || nextWriter.Accepts(eventRow, now, time.Second) ||
		!nextWriter.Accepts(motion.Records[1], now, time.Second) {
		t.Fatalf("event poll discarded predictions or the next motion read used stale state: %+v", nextStats)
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
