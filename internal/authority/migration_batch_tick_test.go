package authority

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func tickBatchRequest(target mesh.Identity, records []HandoffBatchStart) TickHandoffBatch {
	request := TickHandoffBatch{
		TargetNode: target.Node, TargetCell: "east", GeometryVersion: 1,
		Cutoff: time.Unix(10_000, 0), Step: time.Second,
		Moves: make([]HandoffRef, len(records)),
	}
	for i, row := range records {
		request.Moves[i] = HandoffRef{Entity: row.Expected.Authority.Entity, ID: row.Request.ID}
	}
	return request
}

func TestBeginTickHandoffBatchReadsAndPreparesOnce(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	starts := batchStarts(t, s, source, target, MaxHandoffBatch)
	request := tickBatchRequest(target, starts)
	for _, change := range []struct {
		index    int
		velocity float64
		timer    time.Time
	}{
		{0, 11, request.Cutoff.Add(time.Minute)}, // latest velocity still crosses
		{1, 3, time.Time{}},                      // same-cell mover now
		{2, 10, request.Cutoff},                  // timer must run first
		{3, 18, time.Time{}},                     // half-open world maximum
	} {
		current := starts[change.index].Expected
		state := current.State
		if err := state.ApplyKinematics(entity.Command{
			Kind: entity.SetVelocity, Target: state.ID, Vector: foundation.Vec2{X: change.velocity},
		}); err != nil {
			t.Fatal(err)
		}
		update := Update{State: state}
		if !change.timer.IsZero() {
			update.Timers = []Timer{{
				ID: "timer", At: change.timer, Command: entity.Command{
					Kind: entity.Move, Target: state.ID, Vector: foundation.Vec2{X: 5},
				},
			}}
		}
		next, err := s.Commit(ctx, source, current, update)
		if err != nil {
			t.Fatal(err)
		}
		starts[change.index].Expected = next
	}
	want := []int{0, 4, 5, 6, 7, 8, 9, 10, 11}
	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	prepared, err := s.BeginTickHandoffBatch(ctx, source, request)
	if err != nil || !reflect.DeepEqual(prepared.Included, want) || memberIdentity(prepared.Target) != target ||
		prepared.Target.Cell != request.TargetCell || prepared.Target.Endpoint == "" {
		t.Fatalf("prepare cohort = %+v, %v", prepared, err)
	}
	assertReadCounts(t, kv, 1, 1)
	barrier, found, err := kv.Memory.Get(ctx, s.migrationBarrierKey())
	if err != nil || !found {
		t.Fatalf("lookup topology barrier: found=%v, %v", found, err)
	}
	for i, ref := range request.Moves {
		row := storedRecord(t, s, ref.Entity)
		original := starts[i].Expected
		stamp, hasStamp, err := kv.Memory.Get(ctx, s.migrationKey(ref.Entity, ref.ID))
		if err != nil {
			t.Fatal(err)
		}
		if i >= 1 && i <= 3 {
			if row.Revision != original.Revision || row.Migration != nil || hasStamp {
				t.Fatalf("ineligible row %d was prepared: %+v", i, row)
			}
			continue
		}
		m := row.Migration
		if !hasStamp || row.Revision != barrier.Revision || stamp.Revision != barrier.Revision ||
			row.Authority != original.Authority || row.Fencing != original.Fencing || !reflect.DeepEqual(row.State, original.State) ||
			m == nil || m.ID != ref.ID || m.Stage != Transferring || m.Source != source || m.Target != target ||
			m.GeometryVersion != request.GeometryVersion || m.TargetEpoch != original.Authority.Epoch+1 ||
			m.Destination.Position.X != original.State.Position.X+original.State.Velocity.X ||
			m.Destination.Version != original.State.Version+1 || m.Destination.ViewVersion != original.State.ViewVersion+1 ||
			!sameTimers(row.Timers, original.Timers) || !sameTimers(m.Timers, original.Timers) {
			t.Fatalf("row %d differs from exactly one canonical step: %+v", i, row)
		}
	}
}

func TestBeginTickHandoffBatchFencesSnapshot(t *testing.T) {
	ctx := context.Background()
	for _, scenario := range []string{"entity", "source member", "target member", "topology", "new migration stamp", "stale geometry"} {
		t.Run(scenario, func(t *testing.T) {
			kv := &handoffKV{Memory: authoritykv.NewMemory()}
			s, source, target := setupTopology(t, kv)
			starts := batchStarts(t, s, source, target, 2)
			request := tickBatchRequest(target, starts)
			if scenario == "stale geometry" {
				request.GeometryVersion++
			} else {
				kv.before = func() {
					ref := request.Moves[1]
					key := s.recordKey(ref.Entity)
					switch scenario {
					case "source member":
						key = s.memberKey(source.Node)
					case "target member":
						key = s.memberKey(target.Node)
					case "topology":
						key = s.topologyKey()
					case "new migration stamp":
						key = s.migrationKey(ref.Entity, ref.ID)
					}
					value, _, err := kv.Memory.Get(ctx, key)
					if err != nil {
						t.Fatal(err)
					}
					data := value.Data
					if scenario == "new migration stamp" {
						data = []byte{1}
					}
					applied, err := kv.Memory.Transact(ctx, []authoritykv.Check{{Key: key, Revision: value.Revision}},
						[]authoritykv.Write{{Key: key, Data: data}})
					if err != nil || !applied {
						t.Fatalf("mutate %s between read and CAS: %v, %v", key, applied, err)
					}
				}
			}
			kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
			result, err := s.BeginTickHandoffBatch(ctx, source, request)
			if !errors.Is(err, ErrConflict) || len(result.Included) != 0 {
				t.Fatalf("prepare after %s = %+v, %v", scenario, result, err)
			}
			cas := 1
			if scenario == "stale geometry" {
				cas = 0
			}
			assertReadCountsWithPoints(t, kv, 1, cas, cas)
			for i, ref := range request.Moves {
				if r := storedRecord(t, s, ref.Entity); r.Migration != nil {
					t.Fatalf("conflicting CAS prepared row %d: %+v", i, r.Migration)
				}
			}
			if _, found, err := kv.Memory.Get(ctx, s.migrationBarrierKey()); err != nil || found {
				t.Fatalf("conflicting CAS changed migration barrier: %v, %v", found, err)
			}
		})
	}
}

func TestBeginTickHandoffBatchKeepsOnlyEligibleSingleton(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	starts := batchStarts(t, s, source, target, 2)
	request := tickBatchRequest(target, starts)
	due := starts[0].Expected
	due, err := s.Commit(ctx, source, due, Update{State: due.State, Timers: []Timer{{
		ID: "due", At: request.Cutoff, Command: entity.Command{Kind: entity.Move, Target: due.Authority.Entity, Vector: foundation.Vec2{X: 6}},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	prepared, err := s.BeginTickHandoffBatch(ctx, source, request)
	if err != nil || !reflect.DeepEqual(prepared.Included, []int{1}) {
		t.Fatalf("expected one eligible move, got %+v, %v", prepared, err)
	}
	assertReadCounts(t, kv, 1, 1)
	if live := storedRecord(t, s, due.Authority.Entity); live.Revision != due.Revision || live.Migration != nil {
		t.Fatalf("row with due timer was modified: %+v", live)
	}
	ref := request.Moves[1]
	if live := storedRecord(t, s, ref.Entity); live.Migration == nil || live.Migration.ID != ref.ID || live.Migration.Stage != Transferring {
		t.Fatalf("eligible row did not enter Transferring: %+v", live)
	}
}

func TestBeginTickHandoffBatchRetainsUnknownIntent(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	starts := batchStarts(t, s, source, target, 3)
	request := tickBatchRequest(target, starts)
	reqWithoutFirst := request
	reqWithoutFirst.Moves = request.Moves[1:]
	current := starts[0].Expected
	if _, err := s.Commit(ctx, source, current, Update{
		State: current.State, Timers: []Timer{{
			ID: "due", At: request.Cutoff, Command: entity.Command{
				Kind: entity.Move, Target: current.Authority.Entity, Vector: foundation.Vec2{X: 6},
			},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	kv.after = func(applied bool, revision int64, err error) (bool, int64, error) {
		if !applied || revision <= 0 || err != nil {
			t.Fatalf("expected durable write before losing ACK: %v %d %v", applied, revision, err)
		}
		return false, 0, authoritykv.ErrResultUnknown
	}
	result, err := s.BeginTickHandoffBatch(ctx, source, request)
	if !errors.Is(err, authoritykv.ErrResultUnknown) || !reflect.DeepEqual(result.Included, []int{1, 2}) {
		t.Fatalf("ambiguous batch lost eligible refs = %+v, %v", result, err)
	}
	assertReadCounts(t, kv, 1, 1)
	result, err = s.BeginTickHandoffBatch(ctx, source, request)
	if !errors.Is(err, authoritykv.ErrResultUnknown) || !reflect.DeepEqual(result.Included, []int{0, 1, 2}) {
		t.Fatalf("mixed existing and unselected intents = %+v, %v", result, err)
	}
	assertReadCounts(t, kv, 2, 1)
	result, err = s.BeginTickHandoffBatch(ctx, source, reqWithoutFirst)
	if !errors.Is(err, authoritykv.ErrResultUnknown) || !reflect.DeepEqual(result.Included, []int{0, 1}) {
		t.Fatalf("replay did not preserve prior intents = %+v, %v", result, err)
	}
	assertReadCounts(t, kv, 3, 1)
	unselected := storedRecord(t, s, request.Moves[0].Entity)
	if unselected.Migration != nil {
		t.Fatalf("an unselected row was admitted by replay: %+v", unselected.Migration)
	}
	for _, ref := range reqWithoutFirst.Moves {
		current := storedRecord(t, s, ref.Entity)
		if current.Migration == nil || current.Migration.ID != ref.ID || current.Migration.Stage != Transferring {
			t.Fatalf("lost ACK changed original migration: %+v", current)
		}
	}
}

func TestBeginTickHandoffBatchUsesMemberPresentAtRead(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, source, oldTarget := setupTopology(t, kv)
	starts := batchStarts(t, s, source, oldTarget, 2)
	request := tickBatchRequest(oldTarget, starts)
	restart := testMember(oldTarget.Node, "east", "new-boot")
	if err := s.Attach(ctx, restart); err != nil {
		t.Fatal(err)
	}
	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	prepared, err := s.BeginTickHandoffBatch(ctx, source, request)
	if err != nil || prepared.Target != restart || len(prepared.Included) != 2 {
		t.Fatalf("prepare did not use the new target incarnation: %+v, %v", prepared, err)
	}
	assertReadCounts(t, kv, 1, 1)
	newTarget := memberIdentity(restart)
	for _, ref := range request.Moves {
		row := storedRecord(t, s, ref.Entity)
		if row.Migration == nil || row.Migration.Target != newTarget {
			t.Fatalf("prepared intent points to the replaced target: %+v", row)
		}
	}
	reads, writes := kv.batchReads, kv.writes
	for _, stage := range []Stage{Frozen, Transferring} {
		if rows, err := s.AdvanceBatch(ctx, source, source, newTarget, request.Moves, stage); err != nil ||
			len(rows) != len(request.Moves) || rows[0].Migration.Stage != Transferring {
			t.Fatalf("compatibility replay to %s: %+v %v", stage, rows, err)
		}
	}
	if kv.batchReads != reads+2 || kv.writes != writes {
		t.Fatalf("legacy phases rewrote the already sealed snapshot: reads=%d writes=%d", kv.batchReads-reads, kv.writes-writes)
	}
	if rows, err := s.AdvanceBatch(ctx, oldTarget, source, oldTarget, request.Moves, TargetReady); rows != nil || !errors.Is(err, ErrFenced) {
		t.Fatalf("replaced target accepted the original intent: %+v, %v", rows, err)
	}
}

func TestTickHandoffTransferRequiresReadyAndFencesLateReadyAfterAbort(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	index := openWorkIndex(t, s)
	starts := batchStarts(t, s, source, target, 2)
	request := tickBatchRequest(target, starts)
	prepared, err := s.BeginTickHandoffBatch(ctx, source, request)
	if err != nil || len(prepared.Included) != len(starts) {
		t.Fatalf("batch did not prepare: %+v %v", prepared, err)
	}
	for _, entry := range starts {
		id := entry.Expected.Authority.Entity
		row := storedRecord(t, s, id)
		if _, err := s.Commit(ctx, source, row, Update{State: row.State, Timers: row.Timers}); !errors.Is(err, ErrFrozen) {
			t.Fatalf("frozen source could mutate %d: %v", id, err)
		}
		if _, err := s.Commit(ctx, target, row, Update{State: row.State, Timers: row.Timers}); !errors.Is(err, ErrFenced) {
			t.Fatalf("pending destination could mutate %d: %v", id, err)
		}
	}
	targetRows, err := index.List(ctx, target.Node, false)
	if err != nil || len(targetRows.Records) != 0 {
		t.Fatalf("transfer before Ready registered target work: %+v %v", targetRows, err)
	}
	if _, err := s.AdvanceBatch(ctx, source, source, target, request.Moves, Committed); !errors.Is(err, ErrConflict) {
		t.Fatalf("batch committed before Ready: %v", err)
	}
	first := request.Moves[0]
	if _, err := s.Advance(ctx, source, first.Entity, first.ID, Aborted); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AdvanceBatch(ctx, target, source, target, request.Moves, TargetReady); !errors.Is(err, ErrConflict) {
		t.Fatalf("late Ready revived aborted member: %v", err)
	}
	for i, ref := range request.Moves {
		row := storedRecord(t, s, ref.Entity)
		want := Transferring
		if i == 0 {
			want = Aborted
		}
		initial := starts[i].Expected
		if row.Migration.Stage != want || row.Authority != initial.Authority || row.Fencing != initial.Fencing ||
			!reflect.DeepEqual(row.State, initial.State) || !sameTimers(row.Timers, initial.Timers) {
			t.Fatalf("failed Ready changed row %d: %+v", ref.Entity, row)
		}
	}
}
