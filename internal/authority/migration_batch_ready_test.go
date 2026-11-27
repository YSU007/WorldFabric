package authority

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func seedPeerReadyBatch(t testing.TB, s *Store, source, target mesh.Identity, width, payloadBytes int) []HandoffRef {
	t.Helper()
	request, _ := seedTickHandoffBatch(t, s, source, target, width, payloadBytes, false)
	return request.Moves
}

func seedTickHandoffBatch(t testing.TB, s *Store, source, target mesh.Identity,
	width, payloadBytes int, delegate bool,
) (TickHandoffBatch, TickHandoffPreparation) {
	t.Helper()
	starts := seedTickCohort(t, s, source, width, payloadBytes)
	request := readyFixtureRequest(target, starts, delegate)
	prepared, err := s.BeginTickHandoffBatch(context.Background(), source, request)
	if err != nil || len(prepared.Included) != len(starts) || (prepared.Revision > 0) != delegate {
		t.Fatalf("prepare the Ready fixture: included=%v, revision=%d, error=%v", prepared.Included, prepared.Revision, err)
	}
	return request, prepared
}

func readyFixtureRequest(target mesh.Identity, starts []HandoffBatchStart, delegate bool) TickHandoffBatch {
	refs := make([]HandoffRef, len(starts))
	for i, start := range starts {
		refs[i] = HandoffRef{Entity: start.Expected.Authority.Entity, ID: start.Request.ID}
	}
	return TickHandoffBatch{
		TargetNode: target.Node, TargetCell: "east", GeometryVersion: 1,
		Cutoff: time.Unix(1_800_000_000, 0), Step: time.Second, Moves: refs, TargetCommit: delegate,
	}
}

func seedTickCohort(t testing.TB, s *Store, source mesh.Identity, width, payloadBytes int) []HandoffBatchStart {
	t.Helper()
	ctx := context.Background()
	starts := make([]HandoffBatchStart, width)
	private := bytes.Repeat([]byte("x"), payloadBytes)
	for i := range starts {
		before, err := s.Create(ctx, source, entity.Spec{
			Kind: "motion", Position: foundation.Vec2{X: 2}, Velocity: foundation.Vec2{X: 10},
			Components: map[string]entity.Component{
				"public": {Public: true, Data: []byte("unit")}, "private": {Data: private},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		pending := Timer{ID: "keep", At: time.Unix(4102444800, 0).UTC(), Command: entity.Command{
			Target: before.Authority.Entity, Kind: entity.Move, Vector: foundation.Vec2{X: 3},
		}}
		after, err := s.Commit(ctx, source, before, Update{State: before.State, Timers: []Timer{pending}})
		if err != nil {
			t.Fatal(err)
		}
		starts[i] = HandoffBatchStart{Expected: after, Request: Migration{ID: fmt.Sprintf("ready-%02d", i)}}
	}
	return starts
}

type readyWitnessKV struct {
	*authoritykv.Memory
	allow func([]authoritykv.Check, []authoritykv.Write) bool
}

func (k *readyWitnessKV) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	if k.allow != nil && !k.allow(checks, writes) {
		return false, 0, nil
	}
	return k.Memory.TransactRevision(ctx, checks, writes)
}

func TestMarkHandoffBatchReadyWritesEquivalentBytes(t *testing.T) {
	ctx := context.Background()
	for _, name := range []string{"all-transferring", "partially-ready"} {
		t.Run(name, func(t *testing.T) {
			kv := &readyWitnessKV{Memory: authoritykv.NewMemory()}
			s, source, target := setupTopology(t, kv)
			refs := seedPeerReadyBatch(t, s, source, target, 2, 128)
			if name == "partially-ready" {
				if _, err := s.AdvanceBatch(ctx, target, source, target, refs[:1], TargetReady); err != nil {
					t.Fatal(err)
				}
			}
			before := storedRecord(t, s, refs[0].Entity)
			var expectedChecks []authoritykv.Check
			var expectedWrites []authoritykv.Write
			kv.allow = func(checks []authoritykv.Check, writes []authoritykv.Write) bool {
				expectedChecks, expectedWrites = slices.Clone(checks), slices.Clone(writes)
				return false // Retain the identical initial snapshot for the comparison.
			}
			if _, err := s.AdvanceBatch(ctx, target, source, target, refs, TargetReady); !errors.Is(err, ErrConflict) || len(expectedWrites) == 0 {
				t.Fatalf("capture the original transaction from the same snapshot: %v", err)
			}
			kv.allow = func(checks []authoritykv.Check, writes []authoritykv.Write) bool {
				if !slices.Equal(checks, expectedChecks) || !reflect.DeepEqual(writes, expectedWrites) {
					t.Fatal("acknowledgment-only Ready changed transaction checks or write bytes")
				}
				return true
			}
			if err := s.MarkHandoffBatchReady(ctx, target, source, refs); err != nil {
				t.Fatal(err)
			}
			for _, write := range expectedWrites {
				stored, found, err := kv.Get(ctx, write.Key)
				if err != nil || found == write.Delete || !bytes.Equal(stored.Data, write.Data) {
					t.Fatalf("store diverged from expected write for %s: found=%t error=%v", write.Key, found, err)
				}
			}
			first := storedRecord(t, s, refs[0].Entity)
			if first.Migration.Stage != TargetReady || first.Authority != before.Authority || first.Fencing != before.Fencing ||
				!sameTimers(first.Timers, before.Timers) || (name == "partially-ready" && first.Revision != before.Revision) {
				t.Fatal("Ready changed authority or rewrote an already-ready row")
			}
			kv.allow = func([]authoritykv.Check, []authoritykv.Write) bool {
				t.Fatal("idempotent Ready attempted a transaction")
				return false
			}
			if err := s.MarkHandoffBatchReady(ctx, target, source, refs); err != nil {
				t.Fatalf("idempotent Ready: %v", err)
			}
		})
	}
}

func TestMarkHandoffBatchReadyRequiresConfirmedRevision(t *testing.T) {
	ctx := context.Background()
	for _, name := range []string{"lost-ack", "ack-without-revision"} {
		t.Run(name, func(t *testing.T) {
			kv := &handoffKV{Memory: authoritykv.NewMemory()}
			s, source, target := setupTopology(t, kv)
			refs := seedPeerReadyBatch(t, s, source, target, 2, 128)
			before := storedRecord(t, s, refs[0].Entity)
			kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
			kv.after = func(ok bool, revision int64, err error) (bool, int64, error) {
				if !ok || revision <= 0 || err != nil {
					t.Fatalf("fixture did not actually persist Ready: %t, %d, %v", ok, revision, err)
				}
				if name == "lost-ack" {
					return false, 0, authoritykv.ErrResultUnknown
				}
				return true, 0, nil
			}
			if err := s.MarkHandoffBatchReady(ctx, target, source, refs); !errors.Is(err, authoritykv.ErrResultUnknown) {
				t.Fatalf("unconfirmed Ready was acknowledged: %v", err)
			}
			assertReadCounts(t, kv, 1, 1)
			if err := s.MarkHandoffBatchReady(ctx, target, source, refs); err != nil {
				t.Fatal(err)
			}
			assertReadCounts(t, kv, 2, 1)
			committed, err := s.AdvanceBatch(ctx, source, source, target, refs, Committed)
			if err != nil || identity(committed[0].Authority) != target || committed[0].Authority.Epoch != before.Authority.Epoch+1 ||
				committed[0].Fencing == before.Fencing || !sameTimers(committed[0].Timers, before.Timers) {
				t.Fatalf("commit after uncertain Ready: %v", err)
			}
			if _, err := s.Commit(ctx, source, before, Update{State: before.State}); !errors.Is(err, ErrFenced) {
				t.Fatalf("old source fence permitted a write: %v", err)
			}
		})
	}
}

func TestMarkHandoffBatchReadyKeepsCommitFences(t *testing.T) {
	ctx := context.Background()
	for _, name := range []string{"source-replaced", "target-replaced", "same-version-freeze"} {
		t.Run(name, func(t *testing.T) {
			kv := &handoffKV{Memory: authoritykv.NewMemory()}
			s, source, target := setupTopology(t, kv)
			refs := seedPeerReadyBatch(t, s, source, target, 2, 128)
			kv.before = func() {
				if name == "same-version-freeze" {
					live, err := s.Topology(ctx)
					if err != nil {
						t.Fatal(err)
					}
					freeze, err := s.geometryAdmission(live, &topologyAdmission{ChangeID: "freeze", FrozenCells: []foundation.CellID{"east"}})
					if err != nil {
						t.Fatal(err)
					}
					if applied, err := kv.Memory.Transact(ctx, nil, []authoritykv.Write{freeze}); err != nil || !applied {
						t.Fatalf("prepare topology freeze: %t, %v", applied, err)
					}
					return
				}
				member := testMember(source.Node, "west", "new-incarnation")
				if name == "target-replaced" {
					member = testMember(target.Node, "east", "new-incarnation")
				}
				if err := s.Attach(ctx, member); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.MarkHandoffBatchReady(ctx, target, source, refs); !errors.Is(err, ErrConflict) {
				t.Fatalf("Ready did not compare its controls at commit: %v", err)
			}
			for _, ref := range refs {
				if current := storedRecord(t, s, ref.Entity); current.Migration.Stage != Transferring {
					t.Fatalf("failed transaction advanced %d to %s", ref.Entity, current.Migration.Stage)
				}
			}
			want := ErrFenced
			if name == "same-version-freeze" {
				want = ErrFrozen
			}
			if err := s.MarkHandoffBatchReady(ctx, target, source, refs); !errors.Is(err, want) {
				t.Fatalf("retry returned %v, want %v", err, want)
			}
		})
	}
}
