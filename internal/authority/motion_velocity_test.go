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

func TestMotionVelocityProofKeepsCanonicalMigrationAndReceipt(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, owner, target := setupTopology(t, kv)
	start, err := s.Create(ctx, owner, entity.Spec{
		Kind: "subject", Position: foundation.Vec2{X: 2},
		Components: map[string]entity.Component{
			"health":  {Public: true, Data: []byte("10")},
			"private": {Data: []byte("private-state")},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	move := Migration{ID: "cross-to-east", Target: target, TargetCell: "east", GeometryVersion: 1,
		Destination: moving(start.State, 12)}
	if _, err := s.Begin(ctx, owner, start, move); err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		actor mesh.Identity
		stage Stage
	}{{owner, Frozen}, {owner, Transferring}, {target, TargetReady}, {owner, Committing}, {owner, Committed}} {
		if _, err := s.Advance(ctx, step.actor, start.Authority.Entity, move.ID, step.stage); err != nil {
			t.Fatal(err)
		}
	}
	id := start.Authority.Entity
	drive := entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 1}}
	if _, _, err := s.CommitLocalVelocity(ctx, target, "east", commandKey("initial-drive", "start"), drive); err != nil {
		t.Fatal(err)
	}
	old, proof := proveMotionVelocity(t, s, target, id)
	if old.Migration == nil || old.Migration.Stage != Committed || old.Fencing == start.Fencing {
		t.Fatalf("fixture did not persist completed handoff: %v", old.Authority)
	}
	condition := entity.PublicUintCondition{Kind: "subject", Key: "health", NonZero: true}
	input := entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2},
		ExpectedVersion: old.State.Version, ExpectedViewVersion: old.State.ViewVersion}
	bad := input
	bad.ExpectedViewVersion++
	key := commandKey("guarded-proof", "change speed")
	kv.pointReads, kv.batchReads, kv.writes = 0, 0, 0
	if _, err := s.CommitGuardedVelocityFromMotionProof(ctx, target, "east", key, bad, condition, proof); !errors.Is(err, ErrMotionVelocityProof) {
		t.Fatalf("expected-version validation treated proof as current: %v", err)
	}
	assertReadCounts(t, kv, 0, 0)
	got, err := s.CommitGuardedVelocityFromMotionProof(ctx, target, "east", key, input, condition, proof)
	if err != nil {
		t.Fatal(err)
	}
	assertReadCounts(t, kv, 0, 1)
	expected := old
	expected.Revision = got.Revision
	if err := expected.State.ApplyKinematics(input); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(expected, got) {
		t.Fatal("fast input lost fields from the authoritative committed motion record")
	}
	again, replayed, err := s.CommitGuardedLocalVelocity(ctx, target, "east", key, input, condition)
	if err != nil || !replayed || again.Revision != got.Revision {
		t.Fatalf("ordinary guarded input cannot replay the fast receipt: %v replay=%t", err, replayed)
	}
	var entry JournalEntry
	if _, err := s.ReplayJournal(ctx, 0, func(row JournalEntry) error {
		if row.ID == key.ID {
			entry = row
		}
		return nil
	}); err != nil || entry.Effect == nil || !reflect.DeepEqual(*entry.Effect, input) || entry.Outcome != Applied {
		t.Fatalf("missing standard guarded velocity journal effect: %+v (%v)", entry, err)
	}
}

func TestMotionVelocityProofComparesEveryFenceAndMissingReceipt(t *testing.T) {
	for _, mutated := range []string{"record", "member", "topology", "matching-receipt", "changed-receipt"} {
		t.Run(mutated, func(t *testing.T) {
			ctx := context.Background()
			kv := &handoffKV{Memory: authoritykv.NewMemory()}
			s, owner, _ := setupTopology(t, kv)
			start, err := s.Create(ctx, owner, entity.Spec{
				Kind: "subject", Position: foundation.Vec2{X: 2}, Velocity: foundation.Vec2{X: 1},
				Components: map[string]entity.Component{"health": {Public: true, Data: []byte("10")}},
			})
			if err != nil {
				t.Fatal(err)
			}
			id := start.Authority.Entity
			input := entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2}}
			condition := entity.PublicUintCondition{Kind: "subject", Key: "health", NonZero: true}
			key := commandKey("guarded-fences", "change speed")
			if mutated == "matching-receipt" || mutated == "changed-receipt" {
				if _, _, err := s.CommitGuardedLocalVelocity(ctx, owner, "west", key, input, condition); err != nil {
					t.Fatal(err)
				}
				if mutated == "changed-receipt" {
					input.Vector.X++
					key = commandKey(key.ID, "different speed")
				}
			}
			before, proof := proveMotionVelocity(t, s, owner, id)
			replacements := map[string]string{
				"record": s.recordKey(id), "member": s.memberKey(owner.Node), "topology": s.topologyKey(),
			}
			if entry := replacements[mutated]; entry != "" {
				kv.before = func() {
					row, found, err := kv.Memory.Get(ctx, entry)
					if err != nil || !found {
						t.Fatalf("missing mutate fixture key: %v", err)
					}
					ok, err := kv.Memory.Transact(ctx, nil, []authoritykv.Write{{Key: row.Key, Data: row.Data}})
					if err != nil || !ok {
						t.Fatalf("replace fixture key: %v applied=%t", err, ok)
					}
				}
			}
			kv.pointReads, kv.batchReads, kv.writes = 0, 0, 0
			if _, err := s.CommitGuardedVelocityFromMotionProof(ctx, owner, "west", key, input, condition, proof); !errors.Is(err, ErrMotionVelocityCompare) {
				t.Fatalf("did not detect %s change: %v", mutated, err)
			}
			assertReadCountsWithPoints(t, kv, 0, 1, 1)
			if storedRecord(t, s, id).State.Version != before.State.Version {
				t.Fatal("known failed comparison advanced canonical state")
			}
			_, replayed, err := s.CommitGuardedLocalVelocity(ctx, owner, "west", key, input, condition)
			if mutated == "changed-receipt" {
				if !errors.Is(err, ErrOperationConflict) {
					t.Fatalf("ordinary path did not report operation conflict: %v", err)
				}
			} else if err != nil || replayed != (mutated == "matching-receipt") {
				t.Fatalf("ordinary result after known compare: %v replay=%t", err, replayed)
			}
		})
	}
}

func proveMotionVelocity(t *testing.T, s *Store, owner mesh.Identity, id foundation.EntityID) (Record, MotionVelocityProof) {
	t.Helper()
	ctx := context.Background()
	rows, _, err := s.ListTickRevision(ctx, true)
	if err != nil || len(rows) != 1 {
		t.Fatalf("motion rows: %d, %v", len(rows), err)
	}
	writer, err := s.PrepareMotion(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	var proof MotionVelocityProof
	result, readback, err := writer.CommitWithVelocityProofs(ctx, rows, time.Now(), time.Millisecond,
		func(entity foundation.EntityID, p MotionVelocityProof) {
			if entity != id || proof.writer != nil {
				t.Fatal("unexpected duplicate or different motion proof")
			}
			proof = p
		})
	if err != nil || readback || len(result) != 1 || proof.ByteSize() == 0 {
		t.Fatalf("positively acknowledged motion proof: %v readback=%t rows=%d", err, readback, len(result))
	}
	return storedRecord(t, s, id), proof
}

func TestMotionVelocityProofRequiresPositiveRevisionAcknowledgement(t *testing.T) {
	ctx := context.Background()
	for _, ack := range []string{"unknown", "absent", "old"} {
		t.Run(ack, func(t *testing.T) {
			kv := &handoffKV{Memory: authoritykv.NewMemory()}
			s, owner, _ := setupTopology(t, kv)
			start, err := s.Create(ctx, owner, entity.Spec{
				Kind: "subject", Position: foundation.Vec2{X: 2}, Velocity: foundation.Vec2{X: 1},
			})
			if err != nil {
				t.Fatal(err)
			}
			rows, _, err := s.ListTickRevision(ctx, true)
			if err != nil || len(rows) != 1 {
				t.Fatalf("load motion rows: %v", err)
			}
			writer, err := s.PrepareMotion(ctx, owner)
			if err != nil {
				t.Fatal(err)
			}
			kv.after = func(applied bool, revision int64, err error) (bool, int64, error) {
				if !applied || revision <= start.Revision || err != nil {
					t.Fatalf("fixture write did not commit: %t at %d, %v", applied, revision, err)
				}
				switch ack {
				case "unknown":
					return false, 0, authoritykv.ErrResultUnknown
				case "absent":
					return true, 0, nil
				default:
					return true, start.Revision, nil
				}
			}
			_, readback, err := writer.CommitWithVelocityProofs(ctx, rows, time.Now(), time.Millisecond,
				func(foundation.EntityID, MotionVelocityProof) { t.Fatal("unverified transaction produced a proof") })
			if ack == "unknown" && !errors.Is(err, authoritykv.ErrResultUnknown) ||
				ack != "unknown" && err != nil || readback != (ack == "absent") {
				t.Fatalf("ordinary motion acknowledgement changed: readback=%t, %v", readback, err)
			}
		})
	}
}
