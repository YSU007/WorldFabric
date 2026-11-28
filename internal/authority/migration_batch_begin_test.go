package authority

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func batchStarts(t testing.TB, s *Store, source, target mesh.Identity, n int) []HandoffBatchStart {
	t.Helper()
	entries := make([]HandoffBatchStart, n)
	for i := range entries {
		start, err := s.Create(context.Background(), source, entity.Spec{
			Kind: "subject", Position: foundation.Vec2{X: 2}, Velocity: foundation.Vec2{X: 10},
			Components: map[string]entity.Component{"private": {Data: []byte{1}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		destination := moving(start.State, 12)
		destination.Components = map[string]entity.Component{"private": {Data: []byte{1}}}
		entries[i] = HandoffBatchStart{Expected: start, Request: Migration{
			ID: fmt.Sprintf("move-%d", i), Target: target, TargetCell: "east",
			GeometryVersion: 1, Destination: destination,
		}}
	}
	return entries
}

func expectNoBatchBegun(t *testing.T, s *Store, kv *handoffKV, entries []HandoffBatchStart) {
	t.Helper()
	for _, entry := range entries {
		id := entry.Expected.Authority.Entity
		current := storedRecord(t, s, id)
		if current.Migration != nil {
			t.Fatalf("entity %d has partial preparation: %+v", id, current.Migration)
		}
		_, found, err := kv.Memory.Get(context.Background(), s.migrationKey(id, entry.Request.ID))
		if err != nil || found {
			t.Fatalf("entity %d has partial migration stamp: %v %v", id, found, err)
		}
	}
}

func TestBeginBatchAtomicRevisionAndTimers(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	entries := batchStarts(t, s, source, target, MaxHandoffBatch)
	for i, entry := range entries {
		timer := Timer{ID: "future", At: time.Unix(4102444800+int64(i), 0), Command: entity.Command{
			Kind: entity.Move, Target: entry.Expected.Authority.Entity, Vector: foundation.Vec2{X: 3},
		}}
		start, err := s.Commit(ctx, source, entry.Expected, Update{State: entry.Expected.State, Timers: []Timer{timer}})
		if err != nil {
			t.Fatal(err)
		}
		entries[i].Expected = start
		if i%2 == 1 {
			entries[i].Request.Timers = start.Timers
		}
	}
	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	prepared, err := s.BeginBatch(ctx, source, entries)
	if err != nil || len(prepared) != len(entries) {
		t.Fatalf("begin batch = %d rows, %v", len(prepared), err)
	}
	assertReadCounts(t, kv, 1, 1)
	barrier, found, err := kv.Memory.Get(ctx, s.migrationBarrierKey())
	if err != nil || !found || barrier.Revision != prepared[0].Revision {
		t.Fatalf("missing atomic topology barrier: %+v, %v, %v", barrier, found, err)
	}
	for i, got := range prepared {
		start, move := entries[i].Expected, entries[i].Request
		if got.Revision != barrier.Revision || got.Authority != start.Authority || got.Fencing != start.Fencing ||
			!reflect.DeepEqual(got.State, start.State) || !sameTimers(got.Timers, start.Timers) ||
			got.Migration == nil || got.Migration.ID != move.ID || got.Migration.Stage != Preparing ||
			got.Migration.Source != source || got.Migration.SourceEpoch != start.Authority.Epoch ||
			got.Migration.TargetEpoch != start.Authority.Epoch+1 || got.Migration.SourceFencing != start.Fencing ||
			!sameIntent(*got.Migration, move) || !sameTimers(got.Migration.Timers, start.Timers) {
			t.Fatalf("entity %d prepare diverged from its source or intent: %+v", i, got)
		}
		// A request buffer mutation cannot change the acknowledged snapshot.
		move.Destination.Components["private"].Data[0]++
		if got.Migration.Destination.Components["private"].Data[0] != 1 {
			t.Fatalf("entity %d result reused request data", i)
		}
		id := start.Authority.Entity
		stamp, found, err := kv.Memory.Get(ctx, s.migrationKey(id, move.ID))
		if err != nil || !found || stamp.Revision != barrier.Revision {
			t.Fatalf("entity %d missing atomic migration stamp: %+v %v %v", id, stamp, found, err)
		}
		if _, err := s.Commit(ctx, source, got, Update{State: got.State, Timers: got.Timers}); !errors.Is(err, ErrFrozen) {
			t.Fatalf("entity %d remained writable: %v", id, err)
		}
	}
}

func TestBeginBatchRejectsInvalidMemberWithoutWriting(t *testing.T) {
	ctx := context.Background()
	for _, scenario := range []struct {
		name   string
		change func([]HandoffBatchStart)
		want   error
	}{
		{"duplicate entity", func(entries []HandoffBatchStart) { entries[1].Expected = entries[0].Expected }, ErrConflict},
		{"mixed geometry", func(entries []HandoffBatchStart) { entries[1].Request.GeometryVersion++ }, ErrConflict},
		{"stale revision", func(entries []HandoffBatchStart) { entries[1].Expected.Revision-- }, ErrConflict},
		{"stale fence", func(entries []HandoffBatchStart) { entries[1].Expected.Fencing = "stale" }, ErrFenced},
		{"wrong cell", func(entries []HandoffBatchStart) { entries[1].Request.Destination.Position.X = 5 }, ErrConflict},
		{"mutated velocity", func(entries []HandoffBatchStart) { entries[1].Request.Destination.Velocity.X++ }, ErrConflict},
		{"mutated component", func(entries []HandoffBatchStart) {
			entries[1].Request.Destination.Components["private"].Data[0]++
		}, ErrConflict},
		{"changed timer", func(entries []HandoffBatchStart) {
			r := entries[1].Expected
			entries[1].Request.Timers = []Timer{{ID: "extra", At: time.Unix(4102444800, 0), Command: entity.Command{
				Kind: entity.Move, Target: r.Authority.Entity, Vector: r.State.Position,
			}}}
		}, ErrConflict},
		{"business key", func(entries []HandoffBatchStart) {
			key := commandKey("command", "business update")
			entries[1].Request.Key = &key
		}, ErrConflict},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			kv := &handoffKV{Memory: authoritykv.NewMemory()}
			s, source, target := setupTopology(t, kv)
			original := batchStarts(t, s, source, target, 2)
			entries := append([]HandoffBatchStart(nil), original...)
			scenario.change(entries)
			kv.writes = 0
			if _, err := s.BeginBatch(ctx, source, entries); !errors.Is(err, scenario.want) {
				t.Fatalf("reject batch = %v, want %v", err, scenario.want)
			}
			if kv.writes != 0 {
				t.Fatalf("rejected batch attempted %d writes", kv.writes)
			}
			expectNoBatchBegun(t, s, kv, original)
		})
	}
}

func TestBeginBatchCASConflictLeavesAllIntentsUnwritten(t *testing.T) {
	ctx := context.Background()
	for _, conflict := range []string{"entity", "target member", "topology"} {
		t.Run(conflict, func(t *testing.T) {
			kv := &handoffKV{Memory: authoritykv.NewMemory()}
			s, source, target := setupTopology(t, kv)
			entries := batchStarts(t, s, source, target, 2)
			kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
			kv.before = func() {
				key := s.recordKey(entries[1].Expected.Authority.Entity)
				switch conflict {
				case "target member":
					key = s.memberKey(target.Node)
				case "topology":
					key = s.topologyKey()
				}
				value, found, err := kv.Memory.Get(ctx, key)
				if err != nil || !found {
					t.Fatalf("read interleaving key %s: %v %v", key, found, err)
				}
				applied, err := kv.Memory.Transact(ctx, []authoritykv.Check{{Key: key, Revision: value.Revision}},
					[]authoritykv.Write{{Key: key, Data: value.Data}})
				if err != nil || !applied {
					t.Fatalf("interleave key %s: %v %v", key, applied, err)
				}
			}
			if _, err := s.BeginBatch(ctx, source, entries); !errors.Is(err, ErrConflict) {
				t.Fatalf("begin raced %s = %v", conflict, err)
			}
			assertReadCountsWithPoints(t, kv, 1, 1, 1)
			expectNoBatchBegun(t, s, kv, entries)
		})
	}
}

func TestBeginBatchUnknownResultAndExactReplay(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	entries := batchStarts(t, s, source, target, 3)
	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	kv.after = func(applied bool, revision int64, err error) (bool, int64, error) {
		if !applied || revision <= 0 || err != nil {
			t.Fatalf("expected commit before simulated lost acknowledgement: %v %d %v", applied, revision, err)
		}
		return false, 0, authoritykv.ErrResultUnknown
	}
	if _, err := s.BeginBatch(ctx, source, entries[:2]); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("begin unknown = %v", err)
	}
	assertReadCounts(t, kv, 1, 1)
	replay, err := s.BeginBatch(ctx, source, entries[:2])
	if err != nil || len(replay) != 2 || replay[0].Revision != replay[1].Revision ||
		replay[0].Migration.Stage != Preparing || replay[1].Migration.Stage != Preparing {
		t.Fatalf("same intent replay = %+v, %v", replay, err)
	}
	assertReadCounts(t, kv, 2, 1)

	if _, err := s.BeginBatch(ctx, source, entries[1:]); !errors.Is(err, ErrConflict) {
		t.Fatalf("mixed old and new intents = %v", err)
	}
	assertReadCounts(t, kv, 3, 1)
	expectNoBatchBegun(t, s, kv, entries[2:])
}

func TestBeginBatchLimitsAllowUnattemptedFallback(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	entries := batchStarts(t, s, source, target, MaxHandoffBatch+1)
	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	if _, err := s.BeginBatch(ctx, source, entries); !errors.Is(err, ErrHandoffBatchLimit) {
		t.Fatalf("batch width = %v", err)
	}
	assertReadCounts(t, kv, 0, 0)
	kv.batchError = authoritykv.ErrReadLimit
	if _, err := s.BeginBatch(ctx, source, entries[:2]); !errors.Is(err, ErrHandoffBatchLimit) {
		t.Fatalf("batch read response limit = %v", err)
	}
	assertReadCounts(t, kv, 1, 0)
	kv.batchError = nil

	// An otherwise valid large private component can exceed the transaction
	// cap once the source and migration destination both serialize it.
	components := make(map[string]entity.Component)
	for i := range 5 {
		components[fmt.Sprintf("large-%d", i)] = entity.Component{Data: make([]byte, entity.MaxComponentBytes)}
	}
	start, err := s.Create(ctx, source, entity.Spec{
		Kind: "large", Position: foundation.Vec2{X: 2}, Components: components,
	})
	if err != nil {
		t.Fatal(err)
	}
	entries[1].Expected = start
	entries[1].Request.Destination = moving(start.State, 12)
	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	if _, err := s.BeginBatch(ctx, source, entries[:2]); !errors.Is(err, ErrHandoffBatchLimit) {
		t.Fatalf("batch transaction payload limit = %v", err)
	}
	assertReadCounts(t, kv, 1, 0)
	expectNoBatchBegun(t, s, kv, entries[:2])
}
