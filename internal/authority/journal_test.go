package authority

import (
	"context"
	"errors"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

func TestJournalReplaysLegacyAndCommittedEffectsByRevision(t *testing.T) {
	ctx := context.Background()
	kv := &testKV{Store: authoritykv.NewMemory()}
	s, source, _ := setup(t, kv)
	current := createTestEntity(t, s, source)
	id := current.Authority.Entity
	legacy := commandKey("z-legacy", "old writer")
	written, err := kv.Transact(ctx, nil, []authoritykv.Write{{
		Key: s.receiptKey(id, legacy.ID), Data: []byte(legacy.Digest),
	}})
	if err != nil || !written {
		t.Fatalf("create pre-journal receipt: %v", err)
	}
	if found, err := s.LookupReceipt(ctx, id, legacy); err != nil || !found {
		t.Fatalf("legacy receipt unavailable: %v %v", found, err)
	}
	key := commandKey("m-move", "after acknowledgement loss")
	move := entity.Command{Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: 4}}
	kv.arm(nil, func(ok bool, err error) (bool, error) {
		if !ok || err != nil {
			t.Fatalf("expected linearized commit: %v %v", ok, err)
		}
		return false, authoritykv.ErrResultUnknown
	})
	update := Update{State: moving(current.State, 4), Key: &key, Effect: &move}
	if _, err := s.Commit(ctx, source, current, update); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("loss of acknowledgement returned %v", err)
	}
	committed, err := s.Commit(ctx, source, current, update)
	if err != nil || committed.State.Position != move.Vector {
		t.Fatalf("idempotent retry=%+v err=%v", committed, err)
	}
	skippedKey := commandKey("a-skip", "stale deadline")
	skipped, err := s.Commit(ctx, source, committed, Update{
		State: committed.State, Key: &skippedKey, Outcome: Skipped, Effect: &move,
	})
	if err != nil {
		t.Fatal(err)
	}

	stop := errors.New("temporary delivery failure")
	cursor, err := s.ReplayJournal(ctx, 0, func(entry JournalEntry) error {
		if entry.ID == skippedKey.ID {
			return stop
		}
		if entry.ID == legacy.ID {
			if entry.Outcome != Legacy || entry.Effect != nil {
				t.Fatalf("legacy receipt has incompatible metadata: %+v", entry)
			}
		} else if entry.ID != key.ID || entry.Outcome != Applied || entry.Effect == nil ||
			entry.Effect.Vector != move.Vector || entry.Version != committed.State.Version ||
			entry.Revision != committed.Revision || entry.Epoch != current.Authority.Epoch {
			t.Fatalf("wrong committed effect: %+v", entry)
		}
		return nil
	})
	if !errors.Is(err, stop) || cursor != committed.Revision {
		t.Fatalf("cursor advanced despite failure: %d %v", cursor, err)
	}
	n := 0
	final, err := s.ReplayJournal(ctx, cursor, func(entry JournalEntry) error {
		n++
		if entry.ID != skippedKey.ID || entry.Outcome != Skipped || entry.Version != committed.State.Version {
			t.Fatalf("wrong resumed entry: %+v", entry)
		}
		return nil
	})
	if err != nil || n != 1 || final != skipped.Revision {
		t.Fatalf("journal resume: %d deliveries at %d err=%v", n, final, err)
	}
}
