package authority

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func dueTimerCohortFixture(t *testing.T, store *Store, source, target mesh.Identity, width int) (DueTimerHandoffBatch, []Record, []DueTimerHandoffRef) {
	t.Helper()
	ctx := context.Background()
	top, err := store.TopologyState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Unix(1700000000, 0).UTC()
	req := DueTimerHandoffBatch{TargetNode: target.Node, TargetCell: "east", TopologyRevision: top.Revision, Cutoff: at}
	starts := make([]Record, width)
	refs := make([]DueTimerHandoffRef, width)
	for i := range width {
		row := createAt(t, store, source, 2)
		id := row.Authority.Entity
		due := Timer{Group: "march", ID: "a", At: at, Command: entity.Command{
			Target: id, Kind: entity.MoveAndSetComponent, Vector: foundation.Vec2{X: 12},
			Key: "test-travel", Component: entity.Component{Public: true, Data: []byte("arrived")},
		}}
		later := Timer{Group: "march", ID: "b", At: at, Command: entity.Command{
			Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: 13},
		}}
		row, err = store.Commit(ctx, source, row, Update{State: row.State, Timers: []Timer{later, due}})
		if err != nil {
			t.Fatal(err)
		}
		key, err := due.FiringKey()
		if err != nil {
			t.Fatal(err)
		}
		starts[i] = row
		refs[i] = DueTimerHandoffRef{HandoffRef: HandoffRef{Entity: id, ID: fmt.Sprintf("cohort-%d", i)}, Key: key}
		req.Moves = append(req.Moves, DueTimerHandoffStart{DueTimerHandoffRef: refs[i], Revision: row.Revision})
	}
	return req, starts, refs
}

func TestDueTimerHandoffCohortMaintainsAuthorityAndDeadlineIndex(t *testing.T) {
	t.Run("memory", func(t *testing.T) { testDueTimerHandoffCohort(t, authoritykv.NewMemory()) })
	if endpoint := os.Getenv("DWE_TEST_ETCD"); endpoint != "" {
		t.Run("native", func(t *testing.T) {
			backend, err := authoritykv.NewEtcd([]string{endpoint}, nil)
			if err != nil {
				t.Fatal(err)
			}
			testDueTimerHandoffCohort(t, backend)
		})
	}
}

func testDueTimerHandoffCohort(t *testing.T, backend authoritykv.Store) {
	t.Helper()
	ctx := context.Background()
	store, index, source, target := openDeadlineActors(t, backend)
	req, originals, refs := dueTimerCohortFixture(t, store, source, target, MaxDueTimerHandoffBatch)
	requireCandidates := func(actor mesh.Identity, due, recovery int) {
		t.Helper()
		result, err := index.ListEventCandidates(ctx, actor, req.Cutoff)
		if err != nil || result.DeadlineRows != due || result.RecoveryRows != recovery || len(result.Records) != due+recovery {
			t.Fatalf("candidate roles on %s: due=%d recovery=%d rows=%d error=%v", actor.Node,
				result.DeadlineRows, result.RecoveryRows, len(result.Records), err)
		}
	}
	requireCandidates(source, len(refs), 0)
	requireCandidates(target, 0, 0)
	member, sealed, err := store.BeginDueTimerHandoffBatch(ctx, source, req)
	if err != nil || memberIdentity(member) != target || len(sealed) != len(refs) {
		t.Fatalf("cohort seal target=%+v rows=%d error=%v", member, len(sealed), err)
	}
	for i, row := range sealed {
		original := originals[i]
		if row.Revision != sealed[0].Revision || row.Authority != original.Authority ||
			row.Fencing != original.Fencing || !sameTimers(row.Timers, original.Timers) ||
			row.Migration == nil || row.Migration.Stage != Transferring || row.Migration.ID != refs[i].ID ||
			!sameTimers(row.Migration.Timers, original.Timers[:1]) || row.State.Version != original.State.Version {
			t.Fatalf("unexpected sealed row at slot %d: %+v", i, row)
		}
		if hit, err := store.LookupReceipt(ctx, row.Authority.Entity, refs[i].Key); hit || err != nil {
			t.Fatalf("sealed timer has a premature receipt: %t %v", hit, err)
		}
		if _, err := store.Commit(ctx, source, row, Update{State: row.State}); !errors.Is(err, ErrFrozen) {
			t.Fatalf("sealed source allowed mutation: %v", err)
		}
	}
	requireCandidates(source, 0, len(refs))
	requireCandidates(target, 0, 0)
	if rows, proof, err := store.ConfirmDueTimerHandoffBatch(ctx, target, source, refs); len(rows) != 0 ||
		proof.Revision != 0 || !errors.Is(err, ErrConflict) {
		t.Fatalf("Transferring cohort projected before ownership commit: %d %+v %v", len(rows), proof, err)
	}
	if _, err := store.AdvanceDueTimerHandoffBatch(ctx, source, source, target, refs, TargetReady); !errors.Is(err, ErrFenced) {
		t.Fatalf("source recorded Ready: %v", err)
	}
	if _, err := store.AdvanceDueTimerHandoffBatch(ctx, source, source, target, refs, Committing); !errors.Is(err, ErrConflict) {
		t.Fatalf("unacknowledged cohort accepted Committing: %v", err)
	}
	if rows, err := store.AdvanceDueTimerHandoffBatch(ctx, target, source, target, refs, TargetReady); err != nil || len(rows) != len(refs) {
		t.Fatalf("target Ready rows=%d: %v", len(rows), err)
	}
	requireCandidates(target, 0, len(refs))
	if _, err := store.AdvanceDueTimerHandoffBatch(ctx, source, source, target, refs, Committed); !errors.Is(err, ErrConflict) {
		t.Fatalf("cohort skipped Committing: %v", err)
	}
	if _, err := store.AdvanceDueTimerHandoffBatch(ctx, source, source, target, refs, Committing); err != nil {
		t.Fatal(err)
	}
	committed, err := store.AdvanceDueTimerHandoffBatch(ctx, source, source, target, refs, Committed)
	if err != nil || len(committed) != len(refs) {
		t.Fatalf("cohort commit rows=%d error=%v", len(committed), err)
	}
	for i, row := range committed {
		ref, original := refs[i], originals[i]
		if row.Revision != committed[0].Revision || row.Authority.Entity != ref.Entity ||
			identity(row.Authority) != target || row.Authority.Epoch != original.Authority.Epoch+1 ||
			row.Fencing == original.Fencing || row.Fencing != row.Migration.TargetFencing ||
			row.Migration.Stage != Committed || row.State.Position.X != 12 ||
			row.State.Version != original.State.Version+1 || string(row.State.Components["test-travel"].Data) != "arrived" ||
			!sameTimers(row.Timers, original.Timers[:1]) {
			t.Fatalf("unexpected committed row at slot %d: %+v", i, row)
		}
		receipt, found, err := backend.Get(ctx, store.receiptKey(ref.Entity, ref.Key.ID))
		if err != nil || !found || receipt.Revision != row.Revision {
			t.Fatalf("receipt did not share ownership revision for %d: %+v %v %v", ref.Entity, receipt, found, err)
		}
		wantMigrationEvidence(t, store, ref.HandoffRef, Committed, MigrationEvidenceTerminal)
		if _, err := store.Commit(ctx, source, original, Update{State: original.State}); !errors.Is(err, ErrFenced) {
			t.Fatalf("old source authority still writes: %v", err)
		}
	}
	requireCandidates(source, 0, 0)
	requireCandidates(target, len(refs), 0)
	projected, proof, err := store.ConfirmDueTimerHandoffBatch(ctx, target, source, refs)
	if err != nil || len(projected) != len(refs) || proof.Revision != req.TopologyRevision {
		t.Fatalf("projection rows=%d topology=%+v error=%v", len(projected), proof, err)
	}
	for i, row := range projected {
		if row.Revision != committed[i].Revision || row.Fencing != committed[i].Fencing {
			t.Fatalf("activation changed canonical revision or fence: %+v", row)
		}
	}
}

func TestDueTimerHandoffCohortRejectsChangedMemberWithoutPartialWrites(t *testing.T) {
	ctx := context.Background()
	for _, mutate := range []string{"cutoff", "later tie", "duplicate entity", "wrong revision", "changed timer", "racing topology"} {
		t.Run(mutate, func(t *testing.T) {
			kv := &handoffKV{Memory: authoritykv.NewMemory()}
			store, _, source, target := openDeadlineActors(t, kv)
			req, originals, refs := dueTimerCohortFixture(t, store, source, target, 2)
			switch mutate {
			case "cutoff":
				req.Cutoff = req.Cutoff.Add(-time.Nanosecond)
			case "later tie":
				key, err := originals[1].Timers[0].FiringKey()
				if err != nil {
					t.Fatal(err)
				}
				req.Moves[1].Key = key
			case "duplicate entity":
				req.Moves[1] = req.Moves[0]
			case "wrong revision":
				req.Moves[1].Revision--
			case "changed timer":
				row := originals[1]
				_, err := store.Commit(ctx, source, row, Update{State: row.State, Timers: row.Timers[:1]})
				if err != nil {
					t.Fatal(err)
				}
			case "racing topology":
				kv.before = func() {
					key := store.topologyKey()
					row, found, err := kv.Memory.Get(ctx, key)
					if err != nil || !found {
						t.Fatalf("fixture topology read: %v %v", found, err)
					}
					applied, err := kv.Memory.Transact(ctx, []authoritykv.Check{{Key: key, Revision: row.Revision}},
						[]authoritykv.Write{{Key: key, Data: row.Data}})
					if err != nil || !applied {
						t.Fatalf("fixture topology update: %v %v", applied, err)
					}
				}
			}
			kv.writes = 0
			if _, rows, err := store.BeginDueTimerHandoffBatch(ctx, source, req); len(rows) != 0 || !errors.Is(err, ErrConflict) {
				t.Fatalf("invalid cohort yielded %d rows: %v", len(rows), err)
			}
			for _, ref := range refs {
				row := storedRecord(t, store, ref.Entity)
				if row.Migration != nil {
					t.Fatalf("rejected cohort partially froze %d", ref.Entity)
				}
				if _, present, err := kv.Memory.Get(ctx, store.migrationKey(ref.Entity, ref.ID)); present || err != nil {
					t.Fatalf("rejected cohort left a stamp: %t %v", present, err)
				}
			}
			wantWrites := 0
			if mutate == "racing topology" {
				wantWrites = 1 // A rejected atomic CAS proves the race.
			}
			if kv.writes != wantWrites {
				t.Fatalf("unexpected CAS attempts %d, want %d", kv.writes, wantWrites)
			}
		})
	}
}

func TestDueTimerHandoffCohortReconcilesUnknownWithoutRepeatingEffects(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	store, _, source, target := openDeadlineActors(t, kv)
	req, originals, refs := dueTimerCohortFixture(t, store, source, target, 2)
	loseACK := func(ok bool, _ int64, err error) (bool, int64, error) {
		t.Helper()
		if !ok || err != nil {
			t.Fatalf("fixture expected an applied CAS: %t %v", ok, err)
		}
		return false, 0, authoritykv.ErrResultUnknown
	}
	kv.after = loseACK
	if _, rows, err := store.BeginDueTimerHandoffBatch(ctx, source, req); len(rows) != 0 || !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("begin acknowledged an unknown CAS: %d %v", len(rows), err)
	}
	kv.writes = 0
	req.TopologyRevision++ // The original stamp must win over newer topology.
	if _, rows, err := store.BeginDueTimerHandoffBatch(ctx, source, req); len(rows) != 0 || !errors.Is(err, authoritykv.ErrResultUnknown) || kv.writes != 0 {
		t.Fatalf("replayed begin bypassed reconciliation: %d %v %d writes", len(rows), err, kv.writes)
	}
	for _, ref := range refs {
		row := storedRecord(t, store, ref.Entity)
		if row.Migration == nil || row.Migration.ID != ref.ID || row.Migration.Stage != Transferring {
			t.Fatalf("lost original migration after unknown Begin: %+v", row)
		}
	}
	// A live scalar recovery can leave only part of the cohort advanced.
	advance(t, store, target, refs[0].Entity, refs[0].ID, TargetReady)
	if _, err := store.AdvanceDueTimerHandoffBatch(ctx, target, source, target, refs, TargetReady); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AdvanceDueTimerHandoffBatch(ctx, source, source, target, refs, Committing); err != nil {
		t.Fatal(err)
	}
	kv.after = loseACK
	if rows, err := store.AdvanceDueTimerHandoffBatch(ctx, source, source, target, refs, Committed); len(rows) != 0 || !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("commit acknowledged an unknown CAS: %d %v", len(rows), err)
	}
	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	rows, err := store.AdvanceDueTimerHandoffBatch(ctx, source, source, target, refs, Committed)
	if err != nil || len(rows) != len(refs) {
		t.Fatalf("idempotent commit replay rows=%d error=%v", len(rows), err)
	}
	assertReadCounts(t, kv, 1, 0)
	for i, row := range rows {
		ref := refs[i]
		if row.Migration.ID != ref.ID || row.State.Version != originals[i].State.Version+1 ||
			row.Authority.Epoch != originals[i].Authority.Epoch+1 || identity(row.Authority) != target {
			t.Fatalf("replayed settlement changed effect or fence: %+v", row)
		}
	}
	if last, err := store.ReplayJournal(ctx, 0, func(JournalEntry) error {
		t.Fatal("strict integer replay delivered a partial cohort")
		return nil
	}); last != 0 || !errors.Is(err, ErrJournalDuplicateRevision) {
		t.Fatalf("integer journal unexpectedly consumed a shared revision: %d %v", last, err)
	}
	hits := make(map[foundation.EntityID]int)
	stop := errors.New("consumer paused within commit")
	position, err := store.ReplayJournalFrom(ctx, JournalCursor{}, func(entry JournalEntry) error {
		if len(hits) != 0 {
			return stop
		}
		hits[entry.Entity]++
		return nil
	})
	if !errors.Is(err, stop) || position.Revision != rows[0].Revision || position.Entity == 0 {
		t.Fatalf("failed to retain the consumed receipt position: %+v %v", position, err)
	}
	last, err := store.ReplayJournalFrom(ctx, position, func(entry JournalEntry) error {
		if entry.Revision != position.Revision || entry.Entity == position.Entity {
			return fmt.Errorf("resume skipped or repeated a receipt: %+v", entry)
		}
		hits[entry.Entity]++
		return nil
	})
	if err != nil || last.Revision != position.Revision || last.Entity == position.Entity {
		t.Fatalf("shared-revision cursor could not resume: %+v %v", last, err)
	}
	for _, ref := range refs {
		if hits[ref.Entity] != 1 {
			t.Fatalf("entity %d effects=%d", ref.Entity, hits[ref.Entity])
		}
	}
}

func TestDueTimerHandoffCohortConfirmRequiresCurrentProjectionProof(t *testing.T) {
	ctx := context.Background()
	for _, change := range []string{"source detached", "target detached", "changed geometry", "rewritten receipt", "wrong command"} {
		t.Run(change, func(t *testing.T) {
			kv := &handoffKV{Memory: authoritykv.NewMemory()}
			store, _, source, target := openDeadlineActors(t, kv)
			req, _, refs := dueTimerCohortFixture(t, store, source, target, 2)
			if _, _, err := store.BeginDueTimerHandoffBatch(ctx, source, req); err != nil {
				t.Fatal(err)
			}
			if _, err := store.AdvanceDueTimerHandoffBatch(ctx, target, source, target, refs, TargetReady); err != nil {
				t.Fatal(err)
			}
			if _, err := store.AdvanceDueTimerHandoffBatch(ctx, source, source, target, refs, Committing); err != nil {
				t.Fatal(err)
			}
			committed, err := store.AdvanceDueTimerHandoffBatch(ctx, source, source, target, refs, Committed)
			if err != nil {
				t.Fatal(err)
			}

			want := ErrConflict
			switch change {
			case "source detached":
				want = nil
				if err := store.Detach(ctx, source); err != nil {
					t.Fatal(err)
				}
			case "target detached":
				want = ErrFenced
				if err := store.Detach(ctx, target); err != nil {
					t.Fatal(err)
				}
			case "changed geometry":
				_, err := store.ApplyTopology(ctx, mesh.TopologyPlan{ID: "move-boundary", ExpectedVersion: 1,
					Assignments: topologyAssignments(9, source.Node)})
				if err != nil {
					t.Fatal(err)
				}
			case "rewritten receipt":
				key := store.receiptKey(refs[1].Entity, refs[1].Key.ID)
				row, found, err := kv.Memory.Get(ctx, key)
				if !found || err != nil {
					t.Fatalf("expected original receipt: %t %v", found, err)
				}
				applied, err := kv.Memory.Transact(ctx, []authoritykv.Check{{Key: key, Revision: row.Revision}},
					[]authoritykv.Write{{Key: key, Data: row.Data}})
				if !applied || err != nil {
					t.Fatalf("fixture receipt rewrite: %t %v", applied, err)
				}
			case "wrong command":
				refs[1].Key.Digest = commandKey("different", "payload").Digest
			}
			kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
			rows, proof, err := store.ConfirmDueTimerHandoffBatch(ctx, target, source, refs)
			if !errors.Is(err, want) {
				t.Fatalf("confirmation error %v want %v", err, want)
			}
			assertReadCounts(t, kv, 1, 0)
			if want != nil {
				if len(rows) != 0 || proof.Revision != 0 {
					t.Fatalf("proof failure partially projected: %d %+v", len(rows), proof)
				}
				return
			}
			if len(rows) != len(committed) || proof.Revision != req.TopologyRevision ||
				rows[0].Revision != committed[0].Revision || rows[1].Revision != committed[1].Revision {
				t.Fatalf("projection after source expiry changed committed rows: %d %+v", len(rows), proof)
			}
		})
	}
}
