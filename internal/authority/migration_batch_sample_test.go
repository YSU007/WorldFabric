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
)

type sampledHandoffKV struct {
	handoffKV
	keysets [][]string
	filters []map[string]int64
	results [][]string
}

func newSampledHandoffKV() *sampledHandoffKV {
	return &sampledHandoffKV{handoffKV: handoffKV{Memory: authoritykv.NewMemory()}}
}

func (k *sampledHandoffKV) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	k.keysets = append(k.keysets, slices.Clone(keys))
	k.filters = append(k.filters, nil)
	values, err := k.handoffKV.GetMany(ctx, keys)
	k.addResult(values)
	return values, err
}

func (k *sampledHandoffKV) GetManyFiltered(ctx context.Context, keys []string, after map[string]int64) ([]authoritykv.Value, int64, error) {
	k.keysets = append(k.keysets, slices.Clone(keys))
	k.filters = append(k.filters, after)
	k.batchReads++
	values, revision, err := k.Memory.GetManyFiltered(ctx, keys, after)
	k.addResult(values)
	return values, revision, err
}

func (k *sampledHandoffKV) addResult(values []authoritykv.Value) {
	keys := make([]string, 0, len(values))
	for _, value := range values {
		keys = append(keys, value.Key)
	}
	k.results = append(k.results, keys)
}

func (k *sampledHandoffKV) resetReads() {
	k.keysets, k.filters, k.results = nil, nil, nil
	k.batchReads, k.pointReads, k.writes = 0, 0, 0
}

func handoffTickSample(t *testing.T, s *Store) []Record {
	t.Helper()
	records, _, err := s.ListTickRevision(context.Background(), true)
	if err != nil {
		t.Fatal(err)
	}
	return records
}

func requireSampledRead(t *testing.T, s *Store, kv *sampledHandoffKV, request TickHandoffBatch, ordinal int, wantFull bool) {
	t.Helper()
	if len(kv.keysets) <= ordinal {
		t.Fatalf("missing read %d in %v", ordinal, kv.keysets)
	}
	keys := kv.keysets[ordinal]
	if len(keys) != 3+2*len(request.Moves) || !slices.Contains(keys, s.topologyKey()) || !slices.Contains(keys, s.memberKey(request.TargetNode)) {
		t.Fatalf("read %d keys %v", ordinal, keys)
	}
	filters := kv.filters[ordinal]
	if (filters == nil) != wantFull || (!wantFull && len(filters) != len(request.Moves)) {
		t.Fatalf("read %d wrong filters %v", ordinal, filters)
	}
	for _, move := range request.Moves {
		record := s.recordKey(move.Entity)
		if !slices.Contains(keys, record) || !slices.Contains(keys, s.migrationKey(move.Entity, move.ID)) ||
			(!wantFull && filters[record] <= 0) {
			t.Fatalf("unexpected canonical or stamp key in read %d: %v", ordinal, keys)
		}
	}
}

func TestSampledHandoffOmitsCanonicalValuesAndIgnoresOuterPayload(t *testing.T) {
	ctx := context.Background()
	kv := newSampledHandoffKV()
	s, source, target := setupTopology(t, kv)
	starts := batchStarts(t, s, source, target, 2)
	request := tickBatchRequest(target, starts)
	starts[0].Expected = addTimer(t, s, source, starts[0].Expected)
	request.Cutoff = starts[0].Expected.Timers[0].At.Add(-time.Second)
	samples := handoffTickSample(t, s)
	samples[0].State.Components["private"].Data[0] = 9
	samples[0].State.Position.X = 9
	samples[0].Timers[0].At = request.Cutoff
	samples[0].Timers[0].Command.Component.Data = []byte("fabricated")
	samples[0].Deleted = true

	kv.resetReads()
	prepared, err := s.BeginTickHandoffBatchFromSample(ctx, source, request, samples)
	if err != nil || !slices.Equal(prepared.Included, []int{0, 1}) {
		t.Fatalf("sample prepare: %+v, %v", prepared, err)
	}
	assertReadCounts(t, &kv.handoffKV, 1, 1)
	requireSampledRead(t, s, kv, request, 0, false)
	for i, move := range request.Moves {
		key := s.recordKey(move.Entity)
		if kv.filters[0][key] != samples[i].Revision || slices.Contains(kv.results[0], key) {
			t.Fatalf("unchanged canonical record was not filtered: %s, %v", key, kv.results[0])
		}
	}
	row := storedRecord(t, s, request.Moves[0].Entity)
	if row.Deleted || row.State.Position.X != 2 || row.Migration == nil ||
		row.Migration.Destination.Position.X != 12 || row.State.Components["private"].Data[0] != 1 ||
		row.Migration.Destination.Components["private"].Data[0] != 1 ||
		!sameTimers(row.Timers, starts[0].Expected.Timers) ||
		!sameTimers(row.Migration.Timers, starts[0].Expected.Timers) {
		t.Fatalf("outer snapshot changed canonical data or the timer: %+v", row)
	}
}

func TestSampledHandoffInvalidProvenanceUsesFullRead(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []string{"no provenance", "other store", "other entity", "outer revision", "outer fence", "outer authority"} {
		t.Run(tc, func(t *testing.T) {
			kv := newSampledHandoffKV()
			s, source, target := setupTopology(t, kv)
			request := tickBatchRequest(target, batchStarts(t, s, source, target, 2))
			samples := handoffTickSample(t, s)
			switch tc {
			case "no provenance":
				samples[0].tickBase = nil
			case "other store":
				other, err := New(kv, "test/world")
				if err != nil {
					t.Fatal(err)
				}
				samples = handoffTickSample(t, other)
			case "other entity":
				samples[0], samples[1] = samples[1], samples[0]
			case "outer revision":
				samples[0].Revision++
			case "outer fence":
				samples[0].Fencing = "fabricated"
			case "outer authority":
				samples[0].Authority.Epoch++
			}
			kv.resetReads()
			prepared, err := s.BeginTickHandoffBatchFromSample(ctx, source, request, samples)
			if err != nil || !slices.Equal(prepared.Included, []int{0, 1}) {
				t.Fatalf("full-read fallback: %+v, %v", prepared, err)
			}
			assertReadCounts(t, &kv.handoffKV, 1, 1)
			requireSampledRead(t, s, kv, request, 0, true)
		})
	}
}

func TestSampledHandoffReadsMixedStaleRowsBeforeSingleCAS(t *testing.T) {
	ctx := context.Background()
	kv := newSampledHandoffKV()
	s, source, target := setupTopology(t, kv)
	starts := batchStarts(t, s, source, target, 4)
	request := tickBatchRequest(target, starts)
	samples := handoffTickSample(t, s)
	newState := moving(starts[0].Expected.State, 3)
	if _, err := s.Commit(ctx, source, starts[0].Expected, Update{State: newState}); err != nil {
		t.Fatal(err)
	}
	due := Timer{ID: "now-due", At: request.Cutoff, Command: entity.Command{
		Target: request.Moves[1].Entity, Kind: entity.Move, Vector: foundation.Vec2{X: 4},
	}}
	if _, err := s.Commit(ctx, source, starts[1].Expected, Update{State: starts[1].Expected.State, Timers: []Timer{due}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(ctx, source, starts[2].Expected, Update{State: starts[2].Expected.State, Deleted: true}); err != nil {
		t.Fatal(err)
	}

	kv.resetReads()
	prepared, err := s.BeginTickHandoffBatchFromSample(ctx, source, request, samples)
	if err != nil || !slices.Equal(prepared.Included, []int{0, 3}) {
		t.Fatalf("replanned cohort = %+v, %v", prepared, err)
	}
	assertReadCounts(t, &kv.handoffKV, 1, 1)
	requireSampledRead(t, s, kv, request, 0, false)
	for i, move := range request.Moves {
		key := s.recordKey(move.Entity)
		if slices.Contains(kv.results[0], key) != (i != 3) {
			t.Fatalf("mixed read omitted changed or returned unchanged canonical row %s", key)
		}
	}
	row := storedRecord(t, s, request.Moves[0].Entity)
	if row.State.Position.X != 3 || row.Migration == nil || row.Migration.ID != request.Moves[0].ID ||
		row.Migration.Destination.Position.X != 13 || row.Migration.Stage != Transferring {
		t.Fatalf("replan changed ID or integrated from old state: %+v", row)
	}
	for i, move := range request.Moves[1:3] {
		unchanged := storedRecord(t, s, move.Entity)
		_, stamp, err := kv.Memory.Get(ctx, s.migrationKey(move.Entity, move.ID))
		if err != nil || stamp || unchanged.Migration != nil || unchanged.Deleted != (i == 1) {
			t.Fatalf("due/deleted row was written: %+v, stamp=%t, %v", unchanged, stamp, err)
		}
	}
}

func TestSampledHandoffPreservesJoinExpiryAndObservesConcurrentClaim(t *testing.T) {
	ctx := context.Background()
	kv := newSampledHandoffKV()
	s, source, target := setupTopology(t, kv)
	request := tickBatchRequest(target, batchStarts(t, s, source, target, 1))
	spec := entity.Spec{Kind: "player", Position: foundation.Vec2{X: 2}, Velocity: foundation.Vec2{X: 10}}
	key := SpawnKey{Scope: "join", ID: "incoming"}
	grant, _, err := s.CreatePendingJoin(ctx, source, key, spec, request.Cutoff, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	request.Moves = append(request.Moves, HandoffRef{Entity: grant.Entity, ID: "move-join"})
	samples := handoffTickSample(t, s)

	// A join timer due at the tick cutoff must win admission over movement.
	due := request
	due.Cutoff = grant.Deadline
	due.Moves = request.Moves[1:]
	kv.resetReads()
	if result, err := s.BeginTickHandoffBatchFromSample(ctx, source, due, samples[1:]); len(result.Included) != 0 ||
		!errors.Is(err, ErrHandoffBatchLimit) {
		t.Fatalf("due join reservation entered handoff: %+v, %v", result, err)
	}
	assertReadCounts(t, &kv.handoffKV, 1, 0)
	requireSampledRead(t, s, kv, due, 0, false)
	pending := storedRecord(t, s, grant.Entity)
	if !sameTimers(pending.Timers, []Timer{joinExpiryTimer(grant.Entity, grant.Deadline)}) || pending.Migration != nil {
		t.Fatalf("due processing changed reservation: %+v", pending)
	}

	// Claim mutates the canonical record revision while removing the timer.
	// Replanning may move the entity, but must not restore that timer.
	if got, err := s.ClaimJoin(ctx, source, key, "gateway", pending, request.Cutoff); err != nil || got.State != JoinClaimed {
		t.Fatalf("claim before preparation: %+v, %v", got, err)
	}
	kv.resetReads()
	prepared, err := s.BeginTickHandoffBatchFromSample(ctx, source, request, samples)
	if err != nil || !slices.Equal(prepared.Included, []int{0, 1}) {
		t.Fatalf("prepare after claim: %+v, %v", prepared, err)
	}
	assertReadCounts(t, &kv.handoffKV, 1, 1)
	requireSampledRead(t, s, kv, request, 0, false)
	row := storedRecord(t, s, grant.Entity)
	if len(row.Timers) != 0 || row.Migration == nil || len(row.Migration.Timers) != 0 || row.Migration.ID != "move-join" {
		t.Fatalf("stale sample restored a canceled timer: %+v", row)
	}
}

func TestSampledHandoffDoesNotReplayUnknownCommit(t *testing.T) {
	ctx := context.Background()
	kv := newSampledHandoffKV()
	s, source, target := setupTopology(t, kv)
	request := tickBatchRequest(target, batchStarts(t, s, source, target, 2))
	samples := handoffTickSample(t, s)
	kv.resetReads()
	kv.after = func(ok bool, revision int64, err error) (bool, int64, error) {
		if !ok || revision <= 0 || err != nil {
			t.Fatalf("prepare did not durably commit: applied=%t rev=%d err=%v", ok, revision, err)
		}
		return false, 0, errors.Join(authoritykv.ErrResultUnknown, authoritykv.ErrReadMissing)
	}
	initial, err := s.BeginTickHandoffBatchFromSample(ctx, source, request, samples)
	if !errors.Is(err, authoritykv.ErrResultUnknown) || !slices.Equal(initial.Included, []int{0, 1}) {
		t.Fatalf("unknown result lost original cohort: %+v, %v", initial, err)
	}
	assertReadCounts(t, &kv.handoffKV, 1, 1)
	requireSampledRead(t, s, kv, request, 0, false)

	retried, err := s.BeginTickHandoffBatchFromSample(ctx, source, request, samples)
	if !errors.Is(err, authoritykv.ErrResultUnknown) || !slices.Equal(retried.Included, initial.Included) {
		t.Fatalf("migration stamp did not force reconciliation: %+v, %v", retried, err)
	}
	assertReadCounts(t, &kv.handoffKV, 2, 1)
	requireSampledRead(t, s, kv, request, 1, false)
	for _, move := range request.Moves {
		row := storedRecord(t, s, move.Entity)
		if row.Migration == nil || row.Migration.ID != move.ID || row.Migration.Destination.Position.X != 12 {
			t.Fatalf("retry changed prior motion: %+v", row)
		}
	}
}

func TestSampledHandoffReconcilesStampInsertedBeforeCAS(t *testing.T) {
	ctx := context.Background()
	kv := newSampledHandoffKV()
	s, source, target := setupTopology(t, kv)
	starts := batchStarts(t, s, source, target, 2)
	request := tickBatchRequest(target, starts)
	samples := handoffTickSample(t, s)
	kv.resetReads()
	kv.before = func() {
		stamp := s.migrationKey(request.Moves[0].Entity, request.Moves[0].ID)
		ok, err := kv.Memory.Transact(ctx, []authoritykv.Check{{Key: stamp}}, []authoritykv.Write{{Key: stamp, Data: usedMigrationStamp}})
		if !ok || err != nil {
			t.Fatalf("insert migration stamp: %t, %v", ok, err)
		}
	}
	result, err := s.BeginTickHandoffBatchFromSample(ctx, source, request, samples)
	if !errors.Is(err, authoritykv.ErrResultUnknown) || !slices.Equal(result.Included, []int{0, 1}) {
		t.Fatalf("reused ID did not force reconciliation: %+v, %v", result, err)
	}
	assertReadCounts(t, &kv.handoffKV, 2, 1)
	requireSampledRead(t, s, kv, request, 0, false)
	requireSampledRead(t, s, kv, request, 1, true)
	for _, ref := range request.Moves {
		if row := storedRecord(t, s, ref.Entity); row.Migration != nil {
			t.Fatalf("invalid retry wrote record: %+v", row.Migration)
		}
	}
}

func TestSampledHandoffRejectsDuplicateEntityWithoutReading(t *testing.T) {
	ctx := context.Background()
	kv := newSampledHandoffKV()
	s, source, target := setupTopology(t, kv)
	request := tickBatchRequest(target, batchStarts(t, s, source, target, 2))
	samples := handoffTickSample(t, s)
	request.Moves[1] = request.Moves[0]
	samples[1] = samples[0]
	kv.resetReads()
	result, err := s.BeginTickHandoffBatchFromSample(ctx, source, request, samples)
	if !errors.Is(err, ErrConflict) || len(result.Included) != 0 {
		t.Fatalf("duplicate entity was admitted: %+v, %v", result, err)
	}
	assertReadCounts(t, &kv.handoffKV, 0, 0)
}

func TestSampledHandoffDistinguishesReportedErrorFromCompareFailure(t *testing.T) {
	ctx := context.Background()
	kv := newSampledHandoffKV()
	s, source, target := setupTopology(t, kv)
	request := tickBatchRequest(target, batchStarts(t, s, source, target, 2))
	samples := handoffTickSample(t, s)
	kv.resetReads()
	kv.before = func() {
		key := s.recordKey(request.Moves[0].Entity)
		value, found, err := kv.Memory.Get(ctx, key)
		if err != nil || !found {
			t.Fatalf("read fixture record: %t, %v", found, err)
		}
		ok, err := kv.Memory.Transact(ctx, nil, []authoritykv.Write{{Key: key, Data: value.Data}})
		if !ok || err != nil {
			t.Fatalf("advance record revision: %t, %v", ok, err)
		}
	}
	kv.after = func(ok bool, _ int64, err error) (bool, int64, error) {
		if ok || err != nil {
			t.Fatalf("fixture expected a compare conflict, got %t, %v", ok, err)
		}
		// Report an error instead of the transaction's negative acknowledgement.
		return false, 0, ErrConflict
	}
	result, err := s.BeginTickHandoffBatchFromSample(ctx, source, request, samples)
	if !errors.Is(err, ErrConflict) || len(result.Included) != 0 {
		t.Fatalf("backend error changed prepare outcome: %+v, %v", result, err)
	}
	assertReadCounts(t, &kv.handoffKV, 1, 1)
	requireSampledRead(t, s, kv, request, 0, false)
}

func TestSampledHandoffRefreshesFrozenTopologyAdmissionOnCompareFailure(t *testing.T) {
	ctx := context.Background()
	kv := newSampledHandoffKV()
	s, source, target := setupTopology(t, kv)
	request := tickBatchRequest(target, batchStarts(t, s, source, target, 2))
	samples := handoffTickSample(t, s)
	live, err := s.topologyAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	frozen, err := s.geometryAdmission(live.Topology, &topologyAdmission{
		ChangeID: "freeze-destination", FrozenCells: []foundation.CellID{request.TargetCell},
	})
	if err != nil {
		t.Fatal(err)
	}
	kv.resetReads()
	kv.before = func() {
		ok, err := kv.Memory.Transact(ctx, []authoritykv.Check{s.topologyCheck(live)}, []authoritykv.Write{frozen})
		if !ok || err != nil {
			t.Fatalf("install same-version admission: %t, %v", ok, err)
		}
	}
	result, err := s.BeginTickHandoffBatchFromSample(ctx, source, request, samples)
	if !errors.Is(err, ErrFrozen) || len(result.Included) != 0 {
		t.Fatalf("handoff ignored same-version admission freeze: %+v, %v", result, err)
	}
	assertReadCounts(t, &kv.handoffKV, 2, 1)
	requireSampledRead(t, s, kv, request, 0, false)
	requireSampledRead(t, s, kv, request, 1, true)
	for _, sample := range samples {
		if actual := storedRecord(t, s, sample.Authority.Entity); actual.Revision != sample.Revision || actual.Migration != nil {
			t.Fatalf("unadmitted prepare changed canonical record: %+v", actual)
		}
	}
}

func TestSampledHandoffMissingCanonicalRetriesFullRead(t *testing.T) {
	ctx := context.Background()
	kv := newSampledHandoffKV()
	s, source, target := setupTopology(t, kv)
	request := tickBatchRequest(target, batchStarts(t, s, source, target, 2))
	samples := handoffTickSample(t, s)
	key := s.recordKey(request.Moves[0].Entity)
	if ok, err := kv.Memory.Transact(ctx, nil, []authoritykv.Write{{Key: key, Delete: true}}); !ok || err != nil {
		t.Fatalf("delete record before filtered read: %t, %v", ok, err)
	}
	kv.resetReads()
	prepared, err := s.BeginTickHandoffBatchFromSample(ctx, source, request, samples)
	if !errors.Is(err, ErrNotFound) || len(prepared.Included) != 0 {
		t.Fatalf("filtered read inferred a missing record: %+v, %v", prepared, err)
	}
	assertReadCounts(t, &kv.handoffKV, 2, 0)
	requireSampledRead(t, s, kv, request, 0, false)
	requireSampledRead(t, s, kv, request, 1, true)
}

type rawHandoffBackend interface {
	authoritykv.ScopedStore
	authoritykv.RevisionStore
}

func TestSampledHandoffWithoutFilteredBackendUsesFullRead(t *testing.T) {
	ctx := context.Background()
	kv := newSampledHandoffKV()
	s, source, target := setupTopology(t, struct{ rawHandoffBackend }{kv})
	request := tickBatchRequest(target, batchStarts(t, s, source, target, 2))
	samples := handoffTickSample(t, s)
	kv.resetReads()
	prepared, err := s.BeginTickHandoffBatchFromSample(ctx, source, request, samples)
	if err != nil || !slices.Equal(prepared.Included, []int{0, 1}) {
		t.Fatalf("full read on legacy backend: %+v, %v", prepared, err)
	}
	assertReadCounts(t, &kv.handoffKV, 1, 1)
	requireSampledRead(t, s, kv, request, 0, true)
}
