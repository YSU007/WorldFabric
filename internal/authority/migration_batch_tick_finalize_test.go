package authority

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/protocol/mesh"
)

func TestFinalizeTickHandoffBatchAtomicAndReplay(t *testing.T) {
	ctx := context.Background()
	for _, name := range []string{"confirmed", "lost-ack"} {
		t.Run(name, func(t *testing.T) {
			kv := &handoffKV{Memory: authoritykv.NewMemory()}
			s, err := New(kv, "finalize-indexed")
			if err != nil {
				t.Fatal(err)
			}
			index, err := s.EnsureRevisionedWorkIndex(ctx)
			if err != nil {
				t.Fatal(err)
			}
			west, east := testMember("one", "west", "fixture-west"), testMember("two", "east", "fixture-east")
			for _, member := range []mesh.Member{west, east} {
				if err := s.Attach(ctx, member); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := s.EnsureTopology(ctx, topologyBounds, topologyAssignments(10, west.Node)); err != nil {
				t.Fatal(err)
			}
			source, target := memberIdentity(west), memberIdentity(east)
			request, prepared := seedTickHandoffBatch(t, s, source, target, MaxHandoffBatch, 64, true)
			before := make([]Record, len(request.Moves))
			for i, ref := range request.Moves {
				before[i] = storedRecord(t, s, ref.Entity)
			}
			events := s.EnableLifecycleEvents()
			kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
			if name == "lost-ack" {
				kv.after = func(ok bool, revision int64, err error) (bool, int64, error) {
					if !ok || revision <= prepared.Revision || err != nil {
						t.Fatalf("did not intercept a durable Commit: %v, %d, %v", ok, revision, err)
					}
					return false, 0, authoritykv.ErrResultUnknown
				}
			}
			err = s.FinalizeTickHandoffBatch(ctx, target, source, request.Moves, prepared.Revision)
			if (name == "confirmed" && err != nil) || (name == "lost-ack" && !errors.Is(err, authoritykv.ErrResultUnknown)) {
				t.Fatalf("unexpected finalization result: %v", err)
			}
			assertReadCounts(t, kv, 1, 1)
			if err := s.FinalizeTickHandoffBatch(ctx, target, source, request.Moves, prepared.Revision); err != nil {
				t.Fatalf("replay of original delegated cohort: %v", err)
			}
			assertReadCounts(t, kv, 2, 1)
			rows, err := s.ConfirmFinalizedTickHandoffBatch(ctx, target, source, request.Moves)
			if err != nil || len(rows) != len(before) {
				t.Fatalf("confirm committed ownership: %d, %v", len(rows), err)
			}
			assertReadCounts(t, kv, 3, 1)
			wantCommits := uint64(len(rows))
			if name == "lost-ack" {
				wantCommits = 0
			}
			if committed, aborted := s.HandoffOutcomeCounts(); committed != wantCommits || aborted != 0 {
				t.Fatalf("expected %d acknowledged members after replay, got %d %d", wantCommits, committed, aborted)
			}
			spatial := events.Read(runtimeevents.Cursor{}, len(rows), runtimeevents.Filter{Type: runtimeevents.SpatialChanged})
			if name == "lost-ack" {
				if !spatial.Dropped || len(spatial.Events) != 0 {
					t.Fatalf("unconfirmed write or replay manufactured a spatial transition: %+v", spatial)
				}
			} else {
				if spatial.Dropped || len(spatial.Events) != len(rows) {
					t.Fatalf("acknowledged cohort emitted wrong spatial events: %+v", spatial)
				}
				for i, event := range spatial.Events {
					if event.Entity != rows[i].Authority.Entity || event.MigrationID != rows[i].Migration.ID ||
						event.Revision != rows[i].Revision || event.SourceCell != "west" || event.Cell != "east" {
						t.Fatalf("unexpected acknowledged spatial transition: %+v", event)
					}
				}
			}
			for i, row := range rows {
				old := before[i]
				m := row.Migration
				if row.Revision != rows[0].Revision || row.Revision <= prepared.Revision ||
					m.Stage != Committed || m.ID != request.Moves[i].ID ||
					identity(row.Authority) != target || row.Authority.Epoch != old.Authority.Epoch+1 ||
					row.Fencing == old.Fencing || row.Fencing != m.TargetFencing ||
					!reflect.DeepEqual(row.State, old.Migration.Destination) || !sameTimers(row.Timers, old.Timers) {
					t.Fatalf("incorrect committed row: %+v", row)
				}
				stamp, err := s.InspectMigration(ctx, row.Authority.Entity, m.ID)
				if err != nil || stamp.Evidence != MigrationEvidenceTerminal || stamp.Revision != row.Revision ||
					stamp.Metadata.Stage != Committed {
					t.Fatalf("incorrect terminal stamp: %+v, %v", stamp, err)
				}
				if _, err := s.Commit(ctx, source, old, Update{State: old.State}); !errors.Is(err, ErrFenced) {
					t.Fatalf("old source fence granted a write: %v", err)
				}
			}
			westIndex, err := index.List(ctx, source.Node, true)
			if err != nil || len(westIndex.Indexed) != 0 {
				t.Fatalf("source index retained the cohort: %v, %v", westIndex.Indexed, err)
			}
			eastIndex, err := index.List(ctx, target.Node, true)
			if err != nil || len(eastIndex.Indexed) != len(before) {
				t.Fatalf("target index omitted records: %v, %v", eastIndex.Indexed, err)
			}
		})
	}
}

func TestFinalizeTickHandoffBatchRejectsUnconfirmedCohort(t *testing.T) {
	ctx := context.Background()
	for _, name := range []string{"legacy", "subset", "extra", "wrong-revision", "partially-ready", "partial-prepare", "source-expired"} {
		t.Run(name, func(t *testing.T) {
			kv := &handoffKV{Memory: authoritykv.NewMemory()}
			s, source, target := setupTopology(t, kv)
			starts := batchStarts(t, s, source, target, 2)
			request := tickBatchRequest(target, starts)
			request.TargetCommit = name != "legacy"
			if name == "partial-prepare" {
				old := starts[1].Expected
				still := old.State
				if err := still.ApplyKinematics(entity.Command{Target: still.ID, Kind: entity.SetVelocity}); err != nil {
					t.Fatal(err)
				}
				if _, err := s.Commit(ctx, source, old, Update{State: still}); err != nil {
					t.Fatal(err)
				}
			}
			prepared, err := s.BeginTickHandoffBatch(ctx, source, request)
			if err != nil {
				t.Fatal(err)
			}
			before := storedRecord(t, s, request.Moves[0].Entity)
			switch name {
			case "legacy", "partial-prepare":
				if prepared.Revision != 0 {
					t.Fatalf("nondelegated or incomplete Prepare returned proof %d", prepared.Revision)
				}
			default:
				if prepared.Revision != before.Revision {
					t.Fatal("confirmed full Prepare omitted its proof")
				}
			}

			refs, revision := request.Moves, before.Revision
			if name == "subset" || name == "partial-prepare" {
				refs = refs[:1]
			}
			if name == "extra" {
				refs = append(refs, refs[0])
			}
			if name == "wrong-revision" {
				revision++
			}
			if name == "partially-ready" {
				if err := s.MarkHandoffBatchReady(ctx, target, source, refs[1:]); err != nil {
					t.Fatal(err)
				}
			}
			if name == "source-expired" {
				loseSourceMembership(t, s, source, true)
			}
			kv.writes = 0
			err = s.FinalizeTickHandoffBatch(ctx, target, source, refs, revision)
			if (!errors.Is(err, ErrConflict) && !errors.Is(err, ErrFenced)) || kv.writes != 0 {
				t.Fatalf("invalid delegation attempted a write: %v, writes=%d", err, kv.writes)
			}
			if row := storedRecord(t, s, refs[0].Entity); !reflect.DeepEqual(row, before) {
				t.Fatalf("invalid delegation changed the row: %+v", row)
			}
		})
	}
}

func TestFinalizeTickHandoffBatchComparesCanonicalAndControlRevisions(t *testing.T) {
	ctx := context.Background()
	for _, name := range []string{"source", "target", "topology", "record", "stamp"} {
		t.Run(name, func(t *testing.T) {
			kv := &handoffKV{Memory: authoritykv.NewMemory()}
			s, source, target := setupTopology(t, kv)
			request, prepared := seedTickHandoffBatch(t, s, source, target, 2, 64, true)
			ref := request.Moves[1]
			keys := map[string]string{
				"source": s.memberKey(source.Node), "target": s.memberKey(target.Node), "topology": s.topologyKey(),
				"record": s.recordKey(ref.Entity), "stamp": s.migrationKey(ref.Entity, ref.ID),
			}
			kv.before = func() {
				key := keys[name]
				value, found, err := kv.Memory.Get(ctx, key)
				if err != nil || !found {
					t.Fatalf("read fixture key: %v, %v", found, err)
				}
				if ok, err := kv.Memory.Transact(ctx, nil, []authoritykv.Write{{Key: key, Data: value.Data}}); !ok || err != nil {
					t.Fatalf("rewrite fixture revision: %v, %v", ok, err)
				}
			}
			if err := s.FinalizeTickHandoffBatch(ctx, target, source, request.Moves, prepared.Revision); !errors.Is(err, ErrConflict) {
				t.Fatalf("stale %s permitted authority switch: %v", name, err)
			}
			for _, ref := range request.Moves {
				row := storedRecord(t, s, ref.Entity)
				if row.Migration.Stage != Transferring || identity(row.Authority) != source {
					t.Fatalf("failed compare partially committed: %+v", row)
				}
			}
		})
	}
}

func TestConfirmFinalizedTickHandoffBatchFencesFrozenProjection(t *testing.T) {
	ctx := context.Background()
	kv := authoritykv.NewMemory()
	s, source, target := setupTopology(t, kv)
	request, prepared := seedTickHandoffBatch(t, s, source, target, 2, 64, true)
	if err := s.FinalizeTickHandoffBatch(ctx, target, source, request.Moves, prepared.Revision); err != nil {
		t.Fatal(err)
	}
	live, err := s.Topology(ctx)
	if err != nil {
		t.Fatal(err)
	}
	freeze, err := s.geometryAdmission(live, &topologyAdmission{ChangeID: "freeze", FrozenCells: []foundation.CellID{"east"}})
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := kv.Transact(ctx, nil, []authoritykv.Write{freeze}); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if _, err := s.ConfirmFinalizedTickHandoffBatch(ctx, target, source, request.Moves); !errors.Is(err, ErrFrozen) {
		t.Fatalf("frozen target was authorized to publish: %v", err)
	}
}

type finalizationWitnessKV struct {
	*handoffKV
	afterRead func()
}

func (k *finalizationWitnessKV) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	rows, err := k.handoffKV.GetMany(ctx, keys)
	if k.afterRead != nil {
		after := k.afterRead
		k.afterRead = nil
		after()
	}
	return rows, err
}

func TestConfirmFinalizedTickHandoffProjectionSharesExactObservation(t *testing.T) {
	ctx := context.Background()
	kv := &finalizationWitnessKV{handoffKV: &handoffKV{Memory: authoritykv.NewMemory()}}
	s, source, target := setupTopology(t, kv)
	request, prepared := seedTickHandoffBatch(t, s, source, target, MaxHandoffBatch, 64, true)
	if err := s.FinalizeTickHandoffBatch(ctx, target, source, request.Moves, prepared.Revision); err != nil {
		t.Fatal(err)
	}
	before, err := s.TopologyState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	freeze, err := s.geometryAdmission(before.Topology, &topologyAdmission{
		ChangeID: "freeze", FrozenCells: []foundation.CellID{"west"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var frozenRevision int64
	kv.afterRead = func() {
		ok, revision, err := kv.Memory.TransactRevision(ctx, nil, []authoritykv.Write{freeze})
		if !ok || err != nil {
			t.Fatalf("freeze after witness read: %t %v", ok, err)
		}
		frozenRevision = revision
	}
	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	rows, topology, err := s.ConfirmFinalizedTickHandoffProjection(ctx, target, source, request.Moves)
	if err != nil || len(rows) != len(request.Moves) || !reflect.DeepEqual(topology, before) ||
		topology.Revision <= 0 || topology.Revision >= frozenRevision {
		t.Fatalf("witness mixed committed rows with a different layout: rows=%d topology=%+v err=%v", len(rows), topology, err)
	}
	for i, row := range rows {
		if row.Authority.Entity != request.Moves[i].Entity || identity(row.Authority) != target ||
			row.Migration == nil || row.Migration.ID != request.Moves[i].ID || row.Migration.Stage != Committed {
			t.Fatalf("witness lost the original committed cohort: %+v", row)
		}
	}
	assertReadCounts(t, kv.handoffKV, 1, 0)
	rows, topology, err = s.ConfirmFinalizedTickHandoffProjection(ctx, target, source, request.Moves)
	if !errors.Is(err, ErrFrozen) || rows != nil || !reflect.DeepEqual(topology, TopologyState{}) {
		t.Fatalf("fresh witness ignored a frozen source: rows=%+v topology=%+v err=%v", rows, topology, err)
	}
	assertReadCounts(t, kv.handoffKV, 2, 0)
}

func TestConfirmFinalizedTickHandoffProjectionFailsClosed(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	request, prepared := seedTickHandoffBatch(t, s, source, target, 2, 64, true)
	check := func(target, source mesh.Identity, entries []HandoffRef, want error) {
		t.Helper()
		rows, topology, err := s.ConfirmFinalizedTickHandoffProjection(ctx, target, source, entries)
		if !errors.Is(err, want) || rows != nil || !reflect.DeepEqual(topology, TopologyState{}) {
			t.Fatalf("confirmation produced evidence on failure: rows=%+v topology=%+v error=%v want=%v", rows, topology, err, want)
		}
	}

	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	check(target, source, request.Moves, ErrConflict)
	assertReadCounts(t, kv, 1, 0)
	if err := s.FinalizeTickHandoffBatch(ctx, target, source, request.Moves, prepared.Revision); err != nil {
		t.Fatal(err)
	}

	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	otherTarget := target
	otherTarget.Incarnation = "stale-target"
	check(otherTarget, source, request.Moves, ErrFenced)
	wrongSource := source
	wrongSource.Incarnation = "wrong-source"
	check(target, wrongSource, request.Moves, ErrConflict)
	wrongID := []HandoffRef{request.Moves[0], {Entity: request.Moves[1].Entity, ID: "wrong-migration"}}
	check(target, source, wrongID, ErrConflict)
	kv.batchError = authoritykv.ErrReadLimit
	check(target, source, request.Moves, ErrHandoffBatchLimit)
	assertReadCounts(t, kv, 4, 0)
}

func TestBeginRejectsCallerSuppliedDelegation(t *testing.T) {
	ctx := context.Background()
	s, source, target := setupTopology(t, authoritykv.NewMemory())
	starts := batchStarts(t, s, source, target, 1)
	start := &starts[0]
	start.Request.TickFinalizeMembers = 1
	if _, err := s.Begin(ctx, source, start.Expected, start.Request); !errors.Is(err, ErrConflict) {
		t.Fatalf("scalar Begin accepted delegation: %v", err)
	}
	if _, err := s.BeginBatch(ctx, source, starts); !errors.Is(err, ErrConflict) {
		t.Fatalf("generic BeginBatch accepted delegation: %v", err)
	}
	if row := storedRecord(t, s, start.Expected.Authority.Entity); row.Migration != nil {
		t.Fatalf("rejected delegation changed the row: %+v", row)
	}
}
