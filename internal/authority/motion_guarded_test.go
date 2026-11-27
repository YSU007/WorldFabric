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

type guardedMotionKV struct {
	*handoffKV
	reject error
	checks []authoritykv.Check
	puts   []authoritykv.Write
}

func (kv *guardedMotionKV) TransactRevision(ctx context.Context, checks []authoritykv.Check,
	writes []authoritykv.Write,
) (bool, int64, error) {
	kv.checks, kv.puts = checks, writes
	if kv.reject != nil {
		kv.writes++
		return false, 0, kv.reject
	}
	return kv.handoffKV.TransactRevision(ctx, checks, writes)
}

func guardedMotionFixture(t *testing.T) (*guardedMotionKV, *Store, mesh.Identity, mesh.Identity) {
	t.Helper()
	kv := &guardedMotionKV{handoffKV: &handoffKV{Memory: authoritykv.NewMemory()}}
	s, owner, target := setupTopology(t, kv)
	return kv, s, owner, target
}

func guardedMotionRow(t *testing.T, s *Store, owner mesh.Identity, x float64, hp string, size int) Record {
	t.Helper()
	spec := entity.Spec{Kind: "mover", Position: foundation.Vec2{X: x}, Velocity: foundation.Vec2{X: 1},
		Components: map[string]entity.Component{
			"hp": {Public: true, Data: []byte(hp)},
		}}
	if size != 0 {
		spec.Components["private"] = entity.Component{Data: make([]byte, size)}
	}
	r, err := s.Create(context.Background(), owner, spec)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func motionGuard(row Record, id string, velocity float64) GuardedMotionCommand {
	return GuardedMotionCommand{
		Command:   entity.Command{Target: row.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: velocity}},
		Key:       commandKey(id, id),
		Condition: entity.PublicUintCondition{Kind: "mover", Key: "hp", NonZero: true},
	}
}

func assertGuardedMotionUntouched(t *testing.T, s *Store, rows []Record, commands []GuardedMotionCommand) {
	t.Helper()
	for _, original := range rows {
		if got := storedRecord(t, s, original.Authority.Entity); !reflect.DeepEqual(original, got) {
			t.Fatalf("partial guarded movement: before=%+v after=%+v", original, got)
		}
	}
	for _, command := range commands {
		if found, err := s.LookupReceipt(context.Background(), command.Command.Target, command.Key); err != nil || found {
			t.Fatalf("unexpected receipt for %q: found=%t error=%v", command.Key.ID, found, err)
		}
	}
}

func resetGuardedMotionCounts(kv *guardedMotionKV) {
	kv.writes, kv.batchReads, kv.pointReads = 0, 0, 0
}

func TestGuardedMotionCommitsCompleteBatchAndIndividualReceipts(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(100, 0)
	kv, s, owner, _ := guardedMotionFixture(t)
	a := guardedMotionRow(t, s, owner, 2, "17", 2)
	b := guardedMotionRow(t, s, owner, 4, "23", 0)
	c := guardedMotionRow(t, s, owner, 5, "28", 0)
	timer := Timer{ID: "future", At: now.Add(time.Hour), Command: entity.Command{
		Kind: entity.SetVelocity, Target: a.Authority.Entity, Vector: foundation.Vec2{X: 5},
	}}
	a, err := s.Commit(ctx, owner, a, Update{State: a.State, Timers: []Timer{timer}})
	if err != nil {
		t.Fatal(err)
	}
	writer, rows := motionRows(t, s, owner)
	aGuard := motionGuard(a, "changed-velocity", 2)
	aGuard.Command.ExpectedVersion, aGuard.Command.ExpectedViewVersion = a.State.Version, a.State.ViewVersion
	bGuard := motionGuard(b, "unchanged-velocity", 1)
	// Mutating caller-owned captures cannot affect a canonical guard or motion.
	rows[0].State.Components["hp"].Data[0] = 'x'
	rows[1].State.Velocity.X = 99
	rows[2].State.Position.X = 99
	resetGuardedMotionCounts(kv)
	updated, err := writer.CommitGuarded(ctx, rows, []GuardedMotionCommand{bGuard, aGuard}, now, time.Second)
	if err != nil || len(updated) != 3 {
		t.Fatalf("commit = %+v %v", updated, err)
	}
	assertReadCounts(t, kv.handoffKV, 1, 1)
	if len(kv.checks) != 7 || len(kv.puts) != 5 {
		t.Fatalf("checks %d writes %d, want seven/five", len(kv.checks), len(kv.puts))
	}
	positions := []float64{4, 5, 6}
	for i, before := range []Record{a, b, c} {
		wantVersion := before.State.Version + 1
		if i == 0 {
			wantVersion++
		}
		got := updated[i]
		if got.Authority != before.Authority || got.Fencing != before.Fencing ||
			got.State.Position.X != positions[i] || got.State.Version != wantVersion ||
			got.State.ViewVersion != before.State.ViewVersion+1 || got.Revision != updated[0].Revision ||
			!reflect.DeepEqual(got.Timers, before.Timers) || !reflect.DeepEqual(got.State.Components, before.State.Components) ||
			!reflect.DeepEqual(got, storedRecord(t, s, before.Authority.Entity)) {
			t.Fatalf("row %d incorrect committed result: %+v", i, got)
		}
	}
	if updated[0].State.Velocity != aGuard.Command.Vector || updated[1].State.Velocity != bGuard.Command.Vector {
		t.Fatalf("committed guarded velocities = %+v, %+v", updated[0].State.Velocity, updated[1].State.Velocity)
	}
	var receipts []JournalEntry
	if _, err := s.ReplayJournalFrom(ctx, JournalCursor{}, func(entry JournalEntry) error {
		receipts = append(receipts, entry)
		return nil
	}); err != nil || len(receipts) != 2 {
		t.Fatalf("journal = %+v %v", receipts, err)
	}
	for i, guard := range []GuardedMotionCommand{aGuard, bGuard} {
		entry := receipts[i]
		if entry.ID != guard.Key.ID || entry.Digest != guard.Key.Digest || entry.Entity != guard.Command.Target ||
			entry.Outcome != Applied || entry.Epoch != updated[i].Authority.Epoch || entry.Owner != owner.Node ||
			entry.Version != updated[i].State.Version-1 || entry.ViewVersion != updated[i].State.ViewVersion-1 ||
			entry.Revision != updated[i].Revision || entry.Effect == nil || !reflect.DeepEqual(*entry.Effect, guard.Command) {
			t.Fatalf("receipt does not represent logical pre-motion command: %+v", entry)
		}
	}
}

func TestGuardedMotionRejectsSemanticAndEligibilityFailures(t *testing.T) {
	for _, tc := range []struct {
		name         string
		x, requested float64
		hp           string
		want         error
	}{
		{"denied", 2, 2, "0", entity.ErrZeroPublicUint},
		{"bad-component", 2, 2, "x", entity.ErrInvalidPublicUint},
		{"expected-version", 2, 2, "17", entity.ErrVersionConflict},
		{"stop", 2, 0, "17", ErrMotionRecord},
		{"crossing", 7, 4, "17", ErrMotionRecord},
		{"world-edge", 18, 4, "17", ErrMotionRecord},
		{"due-timer", 2, 2, "17", ErrMotionRecord},
		{"migration", 2, 2, "17", ErrMotionRecord},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			now := time.Unix(100, 0)
			kv, s, owner, target := guardedMotionFixture(t)
			if tc.name == "world-edge" {
				owner = target
			}
			row := guardedMotionRow(t, s, owner, tc.x, tc.hp, 0)
			var err error
			switch tc.name {
			case "due-timer":
				timer := Timer{ID: "already-due", At: now, Command: motionGuard(row, "not-executed", 2).Command}
				row, err = s.Commit(ctx, owner, row, Update{State: row.State, Timers: []Timer{timer}})
			case "migration":
				row, err = s.Begin(ctx, owner, row, Migration{ID: "blocked", Target: target, TargetCell: "east",
					GeometryVersion: 1, Destination: moving(row.State, 12)})
			}
			if err != nil {
				t.Fatal(err)
			}
			guard := motionGuard(row, tc.name, tc.requested)
			if tc.name == "expected-version" {
				guard.Command.ExpectedVersion = row.State.Version + 1
			}
			neighbour := guardedMotionRow(t, s, owner, tc.x-1, "17", 0)
			writer, rows := motionRows(t, s, owner)
			resetGuardedMotionCounts(kv)
			got, err := writer.CommitGuarded(ctx, rows, []GuardedMotionCommand{guard}, now, time.Second)
			if got != nil || !errors.Is(err, tc.want) || kv.writes != 0 {
				t.Fatalf("got %+v %v, writes=%d, want %v and no transaction", got, err, kv.writes, tc.want)
			}
			assertGuardedMotionUntouched(t, s, []Record{row, neighbour}, []GuardedMotionCommand{guard})
		})
	}
}

func TestGuardedMotionFencesConcurrentWritesAtomically(t *testing.T) {
	for _, keyKind := range []string{"guarded-row", "plain-row", "member", "topology", "receipt"} {
		t.Run(keyKind, func(t *testing.T) {
			ctx := context.Background()
			kv, s, owner, _ := guardedMotionFixture(t)
			a := guardedMotionRow(t, s, owner, 2, "17", 0)
			b := guardedMotionRow(t, s, owner, 4, "17", 0)
			guard := motionGuard(a, "receipt", 2)
			writer, rows := motionRows(t, s, owner)
			key, want := s.recordKey(a.Authority.Entity), ErrConflict
			switch keyKind {
			case "plain-row":
				key = s.recordKey(b.Authority.Entity)
			case "member":
				key, want = s.memberKey(owner.Node), ErrFenced
			case "topology":
				key, want = s.topologyKey(), ErrFenced
			case "receipt":
				key = s.receiptKey(a.Authority.Entity, guard.Key.ID)
			}
			var compRev int64
			kv.before = func() {
				row, found, err := kv.Memory.Get(ctx, key)
				if err != nil || found != (keyKind != "receipt") {
					t.Fatalf("competing row found=%t, error=%v", found, err)
				}
				write := authoritykv.Write{Key: key, Data: row.Data}
				if keyKind == "receipt" {
					write, err = completeReceipt(write, guard.Key, a, Applied, &guard.Command)
					if err != nil {
						t.Fatal(err)
					}
				}
				ok, revision, err := kv.Memory.TransactRevision(ctx, nil, []authoritykv.Write{write})
				if !ok || err != nil {
					t.Fatalf("competing write applied=%t, error=%v", ok, err)
				}
				compRev = revision
			}
			resetGuardedMotionCounts(kv)
			got, err := writer.CommitGuarded(ctx, rows, []GuardedMotionCommand{guard}, time.Unix(100, 0), time.Second)
			if got != nil || !errors.Is(err, want) || kv.writes != 1 {
				t.Fatalf("losing CAS got %+v %v and %d attempts", got, err, kv.writes)
			}
			if keyKind == "guarded-row" {
				a.Revision = compRev
			}
			if keyKind == "plain-row" {
				b.Revision = compRev
			}
			var absent []GuardedMotionCommand
			if keyKind == "receipt" {
				value, found, err := kv.Memory.Get(ctx, key)
				if err != nil || !found || value.Revision != compRev {
					t.Fatalf("competing receipt replaced by rejected batch: %+v %t %v", value, found, err)
				}
			} else {
				absent = []GuardedMotionCommand{guard}
			}
			assertGuardedMotionUntouched(t, s, []Record{a, b}, absent)
		})
	}
}

func TestGuardedMotionDuplicatesAndLostCommit(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(100, 0)
	kv, s, owner, _ := guardedMotionFixture(t)
	row := guardedMotionRow(t, s, owner, 2, "17", 0)
	guard := motionGuard(row, "original", 2)
	other := motionGuard(row, "other", 3)
	writer, rows := motionRows(t, s, owner)
	resetGuardedMotionCounts(kv)
	for _, added := range []GuardedMotionCommand{guard, other} {
		got, err := writer.CommitGuarded(ctx, rows, []GuardedMotionCommand{guard, added}, now, time.Second)
		if got != nil || !errors.Is(err, ErrGuardedMotionDuplicate) || kv.writes != 0 {
			t.Fatalf("same-target commands returned %+v %v", got, err)
		}
	}
	kv.after = func(applied bool, revision int64, err error) (bool, int64, error) {
		if !applied || revision <= row.Revision || err != nil {
			t.Fatalf("lost acknowledgment setup: applied=%t revision=%d error=%v", applied, revision, err)
		}
		return false, 0, errors.Join(authoritykv.ErrResultUnknown, authoritykv.ErrTransactionLimit)
	}
	got, err := writer.CommitGuarded(ctx, rows, []GuardedMotionCommand{guard}, now, time.Second)
	if got != nil || !errors.Is(err, authoritykv.ErrResultUnknown) || errors.Is(err, ErrMotionLimit) || kv.writes != 1 {
		t.Fatalf("unknown commit classified %+v %v, writes=%d", got, err, kv.writes)
	}
	committed := storedRecord(t, s, row.Authority.Entity)
	if committed.State.Position.X != 4 || committed.State.Version != row.State.Version+2 {
		t.Fatalf("lost acknowledgment did not commit exactly one input and step: %+v", committed)
	}
	same, replayed, err := s.CommitGuardedLocalVelocity(ctx, owner, "west", guard.Key, guard.Command, guard.Condition)
	if err != nil || !replayed || !reflect.DeepEqual(same, committed) || kv.writes != 1 {
		t.Fatalf("scalar reconciliation did not read the committed receipt: %+v %t %v", same, replayed, err)
	}
	writer, rows = motionRows(t, s, owner)
	collision := guard
	collision.Key = commandKey(guard.Key.ID, "different payload")
	collision.Command.Vector.X++
	for _, tc := range []struct {
		guard GuardedMotionCommand
		want  error
	}{
		{guard, ErrGuardedMotionReplay}, {collision, ErrOperationConflict},
	} {
		if got, err := writer.CommitGuarded(ctx, rows, []GuardedMotionCommand{tc.guard}, now, time.Second); got != nil || !errors.Is(err, tc.want) || kv.writes != 1 {
			t.Fatalf("uncertain compound retried: %+v %v, writes=%d", got, err, kv.writes)
		}
	}
	if stored := storedRecord(t, s, row.Authority.Entity); !reflect.DeepEqual(stored, committed) {
		t.Fatal("a compound replay moved the entity again")
	}
	newHealth := committed.State
	newHealth.Version++
	newHealth.ViewVersion++
	newHealth.Components["hp"] = entity.Component{Public: true, Data: []byte("0")}
	dead, err := s.Commit(ctx, owner, committed, Update{State: newHealth})
	if err != nil {
		t.Fatal(err)
	}
	writer, rows = motionRows(t, s, owner)
	resetGuardedMotionCounts(kv)
	if got, err := writer.CommitGuarded(ctx, rows, []GuardedMotionCommand{guard}, now, time.Second); got != nil ||
		!errors.Is(err, entity.ErrZeroPublicUint) || kv.writes != 0 {
		t.Fatalf("receipt bypassed current admission: %+v %v", got, err)
	}
	assertGuardedMotionUntouched(t, s, []Record{dead}, nil)
}

func TestGuardedMotionContradictoryAcknowledgmentsAreUnknown(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reply func(int64) (bool, int64, error)
	}{
		{"no-write-revision", func(int64) (bool, int64, error) { return true, 0, nil }},
		{"failed-with-write-revision", func(revision int64) (bool, int64, error) { return false, revision, nil }},
		{"rejected-with-commit", func(revision int64) (bool, int64, error) {
			return true, revision, authoritykv.ErrTransactionLimit
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			kv, store, owner, _ := guardedMotionFixture(t)
			initial := guardedMotionRow(t, store, owner, 2, "17", 0)
			writer, rows := motionRows(t, store, owner)
			command := motionGuard(initial, "contradictory-ack", 2)
			resetGuardedMotionCounts(kv)
			kv.after = func(ok bool, revision int64, err error) (bool, int64, error) {
				if !ok || err != nil {
					t.Fatalf("contradictory ack fixture did not commit: %t %v", ok, err)
				}
				return tc.reply(revision)
			}
			updated, err := writer.CommitGuarded(ctx, rows, []GuardedMotionCommand{command}, time.Unix(100, 0), time.Second)
			if updated != nil || !errors.Is(err, authoritykv.ErrResultUnknown) || errors.Is(err, ErrMotionLimit) || kv.writes != 1 {
				t.Fatalf("contradictory commit escaped as definitive: %v, writes=%d", err, kv.writes)
			}
			if found, err := store.LookupReceipt(ctx, command.Command.Target, command.Key); !found || err != nil {
				t.Fatalf("lost canonical receipt: %t %v", found, err)
			}
		})
	}
}

func TestGuardedMotionPreservesCapacityAndRejectionErrors(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(100, 0)
	kv, s, owner, _ := guardedMotionFixture(t)
	initial := make([]Record, 9)
	for i := range initial {
		initial[i] = guardedMotionRow(t, s, owner, 2, "17", entity.MaxComponentBytes)
	}
	writer, rows := motionRows(t, s, owner)
	guard := []GuardedMotionCommand{motionGuard(initial[0], "motion", 2)}
	resetGuardedMotionCounts(kv)
	for _, records := range [][]Record{make([]Record, MaxMotionBatch), rows} {
		got, err := writer.CommitGuarded(ctx, records, guard, now, time.Second)
		if got != nil || !errors.Is(err, ErrMotionLimit) || kv.writes != 0 {
			t.Fatalf("bounds reached write: %+v %v, writes=%d", got, err, kv.writes)
		}
	}
	kv.batchError = authoritykv.ErrReadLimit
	got, err := writer.CommitGuarded(ctx, rows[:1], guard, now, time.Second)
	if got != nil || !errors.Is(err, ErrMotionLimit) || !errors.Is(err, authoritykv.ErrReadLimit) || kv.writes != 0 {
		t.Fatalf("read limit escaped classification: %+v %v, writes=%d", got, err, kv.writes)
	}
	kv.batchError = nil
	for _, rejection := range []error{authoritykv.ErrTransactionLimit, authoritykv.ErrRejected} {
		kv.reject = rejection
		resetGuardedMotionCounts(kv)
		got, err := writer.CommitGuarded(ctx, rows[:1], guard, now, time.Second)
		if got != nil || !errors.Is(err, rejection) || errors.Is(err, ErrMotionLimit) != (rejection == authoritykv.ErrTransactionLimit) || kv.writes != 1 {
			t.Fatalf("definitive rejection changed or retried: %+v %v, writes=%d", got, err, kv.writes)
		}
	}
	assertGuardedMotionUntouched(t, s, initial, guard)
}
