package authority

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func readyActivationBatch(t *testing.T, s *Store, source, target mesh.Identity) []HandoffRef {
	t.Helper()
	ctx := context.Background()
	refs, _ := startPhaseBatch(t, s, source, target, 2)
	for _, stage := range []Stage{Frozen, Transferring, TargetReady} {
		actor := source
		if stage == TargetReady {
			actor = target
		}
		if _, err := s.AdvanceBatch(ctx, actor, source, target, refs, stage); err != nil {
			t.Fatal(err)
		}
	}
	return refs
}

func TestConfirmHandoffBatchReadsCanonicalCurrentStateWithoutWriting(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	refs := readyActivationBatch(t, s, source, target)
	committed, err := s.AdvanceBatch(ctx, source, source, target, refs, Committed)
	if err != nil {
		t.Fatal(err)
	}
	first := advance(t, s, target, refs[0].Entity, refs[0].ID, Forwarding)
	first, err = s.Commit(ctx, target, first, Update{State: moving(first.State, 13), Timers: first.Timers})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Detach(ctx, source); err != nil {
		t.Fatal(err)
	}

	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	reversed := []HandoffRef{refs[1], refs[0]}
	got, err := s.ConfirmHandoffBatch(ctx, target, source, reversed)
	if err != nil || !reflect.DeepEqual(got, []Record{committed[1], first}) {
		t.Fatalf("confirmation returned a stale or reordered record: %+v, %v", got, err)
	}
	assertReadCounts(t, kv, 1, 0)

	repeat, err := s.ConfirmHandoffBatch(ctx, target, source, reversed)
	if err != nil || !reflect.DeepEqual(repeat, got) {
		t.Fatalf("repeated confirmation changed persisted state: %+v, %v", repeat, err)
	}
	assertReadCounts(t, kv, 2, 0)

	kv.batchError = authoritykv.ErrReadLimit
	if rows, err := s.ConfirmHandoffBatch(ctx, target, source, reversed); rows != nil || !errors.Is(err, ErrHandoffBatchLimit) {
		t.Fatalf("read limit permitted a non-atomic observation: %+v, %v", rows, err)
	}
	assertReadCounts(t, kv, 3, 0)
}

func TestConfirmHandoffBatchRejectsUncommittedOrMismatchedRows(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	refs := readyActivationBatch(t, s, source, target)
	advance(t, s, source, refs[0].Entity, refs[0].ID, Committed)

	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	if rows, err := s.ConfirmHandoffBatch(ctx, target, source, refs); rows != nil || !errors.Is(err, ErrConflict) {
		t.Fatalf("mixed committed and uncommitted cohort accepted: %+v, %v", rows, err)
	}
	assertReadCounts(t, kv, 1, 0)
	committed := advance(t, s, source, refs[1].Entity, refs[1].ID, Committed)

	wrongID := []HandoffRef{refs[0], {Entity: refs[1].Entity, ID: "unknown"}}
	if rows, err := s.ConfirmHandoffBatch(ctx, target, source, wrongID); rows != nil || !errors.Is(err, ErrConflict) {
		t.Fatalf("wrong migration ID accepted: %+v, %v", rows, err)
	}
	wrongSource := mesh.Identity{Node: source.Node, Incarnation: "other"}
	if rows, err := s.ConfirmHandoffBatch(ctx, target, wrongSource, refs); rows != nil || !errors.Is(err, ErrConflict) {
		t.Fatalf("wrong originating incarnation accepted: %+v, %v", rows, err)
	}
	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	duplicate := []HandoffRef{refs[0], refs[0]}
	if rows, err := s.ConfirmHandoffBatch(ctx, target, source, duplicate); rows != nil || !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate entity accepted: %+v, %v", rows, err)
	}
	assertReadCounts(t, kv, 0, 0)

	replacement := Migration{ID: "replacement", Target: source, TargetCell: "west", GeometryVersion: 1, Destination: moving(committed.State, 2)}
	if _, err := s.Begin(ctx, target, committed, replacement); err != nil {
		t.Fatal(err)
	}
	if rows, err := s.ConfirmHandoffBatch(ctx, target, source, refs); rows != nil || !errors.Is(err, ErrConflict) {
		t.Fatalf("late activation found a superseded migration: %+v, %v", rows, err)
	}
}

func TestConfirmHandoffBatchRejectsStaleTopologyOrMember(t *testing.T) {
	ctx := context.Background()
	for _, reason := range []string{"stale-topology", "stale-member"} {
		t.Run(reason, func(t *testing.T) {
			kv := &handoffKV{Memory: authoritykv.NewMemory()}
			s, source, target := setupTopology(t, kv)
			refs := readyActivationBatch(t, s, source, target)
			if _, err := s.AdvanceBatch(ctx, source, source, target, refs, Committed); err != nil {
				t.Fatal(err)
			}
			want := ErrConflict
			if reason == "stale-topology" {
				changed, err := s.ApplyTopology(ctx, mesh.TopologyPlan{
					ID: "move-boundary", ExpectedVersion: 1, Assignments: topologyAssignments(9, source.Node),
				})
				if err != nil || changed.Version != 2 {
					t.Fatalf("fixture topology change: %+v, %v", changed, err)
				}
			} else {
				want = ErrFenced
				if err := s.Attach(ctx, testMember(target.Node, "east", "fresh-boot")); err != nil {
					t.Fatal(err)
				}
			}
			kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
			if rows, err := s.ConfirmHandoffBatch(ctx, target, source, refs); rows != nil || !errors.Is(err, want) {
				t.Fatalf("activation accepted %s: %+v, %v", reason, rows, err)
			}
			assertReadCounts(t, kv, 1, 0)
		})
	}
}

func TestConfirmHandoffBatchFencesForwardingReplay(t *testing.T) {
	ctx := context.Background()
	for _, reason := range []string{"different-fence", "missing-fence", "different-epoch"} {
		t.Run(reason, func(t *testing.T) {
			kv := &handoffKV{Memory: authoritykv.NewMemory()}
			s, source, target := setupTopology(t, kv)
			refs := readyActivationBatch(t, s, source, target)
			if _, err := s.AdvanceBatch(ctx, source, source, target, refs, Committed); err != nil {
				t.Fatal(err)
			}
			current := advance(t, s, target, refs[1].Entity, refs[1].ID, Forwarding)
			switch reason {
			case "different-fence":
				current.Fencing += "-other"
			case "missing-fence":
				current.Migration.TargetFencing = ""
			case "different-epoch":
				current.Authority.Epoch++
			}
			// Simulate a stale migration marker in a readable canonical row.
			data, err := json.Marshal(current)
			if err != nil {
				t.Fatal(err)
			}
			key := s.recordKey(current.Authority.Entity)
			ok, err := kv.Memory.Transact(ctx, []authoritykv.Check{s.recordCheck(current)}, []authoritykv.Write{{Key: key, Data: data}})
			if !ok || err != nil {
				t.Fatalf("fixture generation: %t, %v", ok, err)
			}
			kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
			if rows, err := s.ConfirmHandoffBatch(ctx, target, source, refs); rows != nil || !errors.Is(err, ErrFenced) {
				t.Fatalf("forwarding replay lacks a valid fence: %+v, %v", rows, err)
			}
			assertReadCounts(t, kv, 1, 0)
		})
	}
}

func TestDirectBatchCommitRequiresEveryTargetReady(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	refs, originals := startPhaseBatch(t, s, source, target, 2)
	for _, stage := range []Stage{Frozen, Transferring} {
		if _, err := s.AdvanceBatch(ctx, source, source, target, refs, stage); err != nil {
			t.Fatal(err)
		}
	}
	advance(t, s, target, refs[0].Entity, refs[0].ID, TargetReady)

	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	if rows, err := s.AdvanceBatch(ctx, source, source, target, refs, Committed); rows != nil || !errors.Is(err, ErrConflict) {
		t.Fatalf("commit without one durable Ready succeeded: %+v, %v", rows, err)
	}
	assertReadCounts(t, kv, 1, 0)
	for i, id := range refs {
		row, err := s.Get(ctx, id.Entity)
		if err != nil || row.Authority != originals[i].Authority || row.Fencing != originals[i].Fencing {
			t.Fatalf("commit despite incomplete Ready displaced a source: %+v, %v", row, err)
		}
	}
	advance(t, s, target, refs[1].Entity, refs[1].ID, TargetReady)
	committed, err := s.AdvanceBatch(ctx, source, source, target, refs, Committed)
	if err != nil {
		t.Fatal(err)
	}
	for i, row := range committed {
		if identity(row.Authority) != target || row.Authority.Epoch != originals[i].Authority.Epoch+1 ||
			row.Fencing == originals[i].Fencing {
			t.Fatalf("commit after durable Ready did not transfer once: %+v", row)
		}
	}
}
