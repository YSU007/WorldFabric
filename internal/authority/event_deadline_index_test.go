package authority

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type deadlineIndexKV struct {
	*authoritykv.Memory
	lose        func([]authoritykv.Write) bool
	beforeExact func()
	bounded     bool
	exactKeys   []string
}

func (k *deadlineIndexKV) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	ok, err := k.Memory.Transact(ctx, checks, writes)
	if ok && err == nil && k.lose != nil && k.lose(writes) {
		k.lose = nil
		return false, authoritykv.ErrResultUnknown
	}
	return ok, err
}

func (k *deadlineIndexKV) ReadWindows(ctx context.Context, windows [2]authoritykv.ReadWindow, keys []string) (authoritykv.WindowSnapshot, error) {
	if k.bounded {
		for i := range windows {
			windows[i].Limit = 2
		}
	}
	return k.Memory.ReadWindows(ctx, windows, keys)
}

func (k *deadlineIndexKV) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	if hook := k.beforeExact; hook != nil {
		k.beforeExact = nil
		hook()
	}
	k.exactKeys = append(k.exactKeys, keys...)
	return k.Memory.GetMany(ctx, keys)
}

func TestDeadlineIndexBackfillResumesWithFencedAdmission(t *testing.T) {
	ctx := context.Background()
	kv := &deadlineIndexKV{Memory: authoritykv.NewMemory()}
	store, source, target := setupTopology(t, kv)
	row := addTimer(t, store, source, createAt(t, store, source, 3))
	id := row.Authority.Entity
	deadline := row.Timers[0].At
	if _, err := store.EnsureEventDeadlineWorkIndex(ctx, 0); !errors.Is(err, ErrWorkIndexOnline) {
		t.Fatalf("upgrade over online members: %v", err)
	}
	for _, actor := range []mesh.Identity{source, target} {
		if err := store.Detach(ctx, actor); err != nil {
			t.Fatal(err)
		}
	}
	ghostKey := store.eventDeadlinePrefix(source.Node) + "partial-unpublished-value"
	if ok, err := kv.Transact(ctx, nil, []authoritykv.Write{{Key: ghostKey, Data: eventWorkIndexV1}}); err != nil || !ok {
		t.Fatalf("seed partial index = %v %v", ok, err)
	}
	newMember := testMember(source.Node, row.Authority.Cell, "boot-v5")
	expectPending := func(phase byte) {
		t.Helper()
		if _, actual, err := store.workSchema(ctx); err != nil || actual != phase {
			t.Fatalf("pending phase = %x %v, want %x", actual, err, phase)
		}
		if err := store.AttachWithEventDeadlineWorkIndex(ctx, newMember, 0); !errors.Is(err, ErrWorkIndexUpgrade) {
			t.Fatalf("new member admitted during cutover: %v", err)
		}
		if err := store.Attach(ctx, newMember); !errors.Is(err, ErrWorkIndexUpgrade) {
			t.Fatalf("old member admitted during cutover: %v", err)
		}
	}
	for _, check := range []struct {
		phase byte
		lose  func(authoritykv.Write) bool
	}{
		{workSchemaV5Clean, func(write authoritykv.Write) bool { return write.Key == ghostKey && write.Delete }},
		{workSchemaV5Rebuild, func(write authoritykv.Write) bool {
			return strings.HasPrefix(write.Key, store.eventDeadlinePrefix(source.Node)) && !write.Delete
		}},
	} {
		kv.lose = func(writes []authoritykv.Write) bool {
			for _, write := range writes {
				if check.lose(write) {
					return true
				}
			}
			return false
		}
		if _, err := store.EnsureEventDeadlineWorkIndex(ctx, 0); !errors.Is(err, authoritykv.ErrResultUnknown) {
			t.Fatalf("lost operation acknowledgement in phase %x: %v", check.phase, err)
		}
		expectPending(check.phase)
	}
	kv.lose = func(writes []authoritykv.Write) bool {
		return len(writes) == 1 && writes[0].Key == store.workSchemaKey() &&
			len(writes[0].Data) == 1 && writes[0].Data[0] == workSchemaV5
	}
	// Use another Store so the V4-era handle remains fenced even if someone
	// attempts to supply the newly attached identity to it.
	upgraded, err := New(kv, "test/world")
	if err != nil {
		t.Fatal(err)
	}
	index, err := upgraded.EnsureEventDeadlineWorkIndex(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.EnsureEventSettledWorkIndex(ctx, 0); !errors.Is(err, ErrEventDeadlineIndexRequired) {
		t.Fatalf("V4 opened selected V5 index: %v", err)
	}
	if err := upgraded.AttachWithEventDeadlineWorkIndex(ctx, newMember, 0); err != nil {
		t.Fatal(err)
	}
	newActor := memberIdentity(newMember)
	if _, found, err := kv.Get(ctx, ghostKey); err != nil || found {
		t.Fatalf("unpublished stale key remained: %t %v", found, err)
	}
	result, err := index.ListEventCandidates(ctx, newActor, deadline)
	if err != nil || result.DeadlineRows != 1 || result.RecoveryRows != 0 ||
		len(result.Records) != 1 || result.Records[0].Authority.Entity != id ||
		result.Records[0].Authority.Incarnation != source.Incarnation || !result.OldestDue.Equal(deadline) {
		t.Fatalf("backfilled row = %+v %v", result, err)
	}
	if _, err := index.ListEventCandidates(ctx, source, deadline); !errors.Is(err, ErrNoMember) {
		t.Fatalf("departed incarnation read: %v", err)
	}
	recovered, err := upgraded.Recover(ctx, newActor, id)
	if err != nil || recovered.Authority.Epoch <= row.Authority.Epoch || recovered.Fencing == row.Fencing {
		t.Fatalf("recover with same deadline = %+v, %v", recovered, err)
	}
	if _, err := store.Commit(ctx, newActor, recovered, Update{State: recovered.State}); !errors.Is(err, errWorkSchemaChange) {
		t.Fatalf("stale writer removed V5 timer: %v", err)
	}
	if _, err := upgraded.Commit(ctx, newActor, recovered, Update{State: recovered.State}); err != nil {
		t.Fatal(err)
	}
	result, err = index.ListEventCandidates(ctx, newActor, deadline)
	if err != nil || result.DeadlineRows != 0 || len(result.Records) != 0 {
		t.Fatalf("cancelled deadline remained: %+v %v", result, err)
	}
}

func openDeadlineActors(t *testing.T, kv authoritykv.Store) (*Store, *WorkIndex, mesh.Identity, mesh.Identity) {
	t.Helper()
	ctx := context.Background()
	store, err := New(kv, "event-deadline-candidates")
	if err != nil {
		t.Fatal(err)
	}
	index, err := store.EnsureEventDeadlineWorkIndex(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	west, east := testMember("one", "west", "v5-west"), testMember("two", "east", "v5-east")
	for _, member := range []mesh.Member{west, east} {
		if err := store.AttachWithEventDeadlineWorkIndex(ctx, member, 0); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.EnsureTopology(ctx, topologyBounds, topologyAssignments(10, west.Node)); err != nil {
		t.Fatal(err)
	}
	return store, index, memberIdentity(west), memberIdentity(east)
}

func TestDeadlineIndexTracksHandoffAndReceiptAtOwnershipCommit(t *testing.T) {
	ctx := context.Background()
	kv := authoritykv.NewMemory()
	store, index, source, target := openDeadlineActors(t, kv)
	row := addTimer(t, store, source, createAt(t, store, source, 3))
	id := row.Authority.Entity
	cutoff := row.Timers[0].At
	nextTimer := Timer{ID: "arrival", At: cutoff.Add(time.Minute), Command: entity.Command{
		Kind: entity.Move, Target: id, Vector: foundation.Vec2{X: 17},
	}}
	row, err := store.Commit(ctx, source, row, Update{State: row.State, Timers: append(row.Timers, nextTimer)})
	if err != nil {
		t.Fatal(err)
	}
	expect := func(actor mesh.Identity, until time.Time, due, recovery int) {
		t.Helper()
		sample, err := index.ListEventCandidates(ctx, actor, until)
		if err != nil || sample.DeadlineRows != due || sample.RecoveryRows != recovery ||
			len(sample.Records) != due+recovery || sample.Topology == nil {
			t.Fatalf("%v candidature: %+v %v", actor.Node, sample, err)
		}
		if len(sample.Records) > 0 && sample.Records[0].Authority.Entity != id {
			t.Fatalf("incorrect canonical entity: %+v", sample.Records[0])
		}
	}
	expect(source, cutoff.Add(-time.Nanosecond), 0, 0)
	expect(source, cutoff, 1, 0)
	key, err := row.Timers[0].FiringKey()
	if err != nil {
		t.Fatal(err)
	}
	move := transfer(row, target, "original-deadline")
	move.Timers, move.Key, move.Effect = []Timer{nextTimer}, &key, &row.Timers[0].Command
	topology, err := store.TopologyState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.BeginDueTimerTransfer(ctx, source, row, move, cutoff, topology.Revision); err != nil {
		t.Fatal(err)
	}
	expect(source, cutoff, 0, 1)
	expect(target, cutoff, 0, 0)
	advance(t, store, target, id, move.ID, TargetReady)
	expect(source, cutoff, 0, 1)
	expect(target, cutoff, 0, 1)
	committed := advance(t, store, source, id, move.ID, Committed)
	expect(source, nextTimer.At, 0, 0)
	expect(target, cutoff, 0, 0)
	expect(target, nextTimer.At, 1, 0)
	if found, err := store.LookupReceipt(ctx, id, key); err != nil || !found {
		t.Fatalf("receipt at new ownership = %t %v", found, err)
	}
	replay := advance(t, store, target, id, move.ID, Committed)
	if replay.Revision != committed.Revision || replay.Authority.Epoch != committed.Authority.Epoch {
		t.Fatalf("replay changed owner state: %+v > %+v", replay, committed)
	}
}

func TestDeadlineIndexBoundedCursorAndSupersededNomination(t *testing.T) {
	ctx := context.Background()
	kv := &deadlineIndexKV{Memory: authoritykv.NewMemory(), bounded: true}
	store, index, source, _ := openDeadlineActors(t, kv)
	due := time.Unix(920, 0)
	var rows []Record
	for range 3 {
		rows = append(rows, addTimer(t, store, source, createAt(t, store, source, 2)))
	}
	for _, expected := range [][]Record{rows[:2], rows[2:], rows[:2]} {
		candidates, err := index.ListEventCandidates(ctx, source, due)
		if err != nil || len(candidates.Records) != len(expected) {
			t.Fatalf("bounded scan: records=%d want=%d %v", len(candidates.Records), len(expected), err)
		}
		for i, row := range candidates.Records {
			if row.Authority.Entity != expected[i].Authority.Entity {
				t.Fatalf("cursor mismatch: %d != %d", row.Authority.Entity, expected[i].Authority.Entity)
			}
		}
	}
	// The due marker was selected before cancellation. A newer canonical
	// row supersedes it, so the candidate must never be run.
	kv.beforeExact = func() {
		last := rows[2]
		if _, err := store.Commit(ctx, source, last, Update{State: last.State}); err != nil {
			t.Fatal(err)
		}
	}
	candidates, err := index.ListEventCandidates(ctx, source, due)
	if err != nil || candidates.DeadlineRows != 1 || len(candidates.Records) != 0 {
		t.Fatalf("superseded nomination = %+v %v", candidates, err)
	}
}

func TestDeadlineIndexReassignsTimedRecordWithGeometry(t *testing.T) {
	ctx := context.Background()
	store, index, west, east := openDeadlineActors(t, authoritykv.NewMemory())
	old := addTimer(t, store, west, createAt(t, store, west, 8))
	plan := mesh.TopologyPlan{
		ID: "shift-deadline-partition", ExpectedVersion: 1, Assignments: topologyAssignments(6, west.Node),
	}
	if top, err := store.ApplyTopology(ctx, plan); err != nil || top.Version != 2 {
		t.Fatalf("switch layout = %+v %v", top, err)
	}
	at := old.Timers[0].At
	departed, err := index.ListEventCandidates(ctx, west, at)
	if err != nil || departed.DeadlineRows != 0 || len(departed.Records) != 0 {
		t.Fatalf("former owner deadline remains = %+v %v", departed, err)
	}
	arrived, err := index.ListEventCandidates(ctx, east, at)
	if err != nil || arrived.DeadlineRows != 1 || len(arrived.Records) != 1 {
		t.Fatalf("new owner deadline missing = %+v %v", arrived, err)
	}
	now := arrived.Records[0]
	if now.Authority.Entity != old.Authority.Entity || now.Authority.Epoch != old.Authority.Epoch+1 ||
		!now.Timers[0].At.Equal(at) || now.Fencing == old.Fencing {
		t.Fatalf("deadline or authority was not preserved = %+v", now)
	}
	if _, err := store.Commit(ctx, west, old, Update{State: old.State}); !errors.Is(err, ErrFenced) {
		t.Fatalf("former owner settled deadline: %v", err)
	}
}

func TestDeadlineIndexSkipsReservedCanonicalReadsAndAdvancesRawPage(t *testing.T) {
	ctx := context.Background()
	kv := &deadlineIndexKV{Memory: authoritykv.NewMemory(), bounded: true}
	store, index, source, _ := openDeadlineActors(t, kv)
	due := time.Unix(920, 0)
	var byCreation []Record
	for _, seconds := range []int{2, 0, 1, 3} {
		row := addTimer(t, store, source, createAt(t, store, source, 2))
		timer := row.Timers[0]
		timer.At = due.Add(time.Duration(seconds) * time.Second)
		row, err := store.Commit(ctx, source, row, Update{State: row.State, Timers: []Timer{timer}})
		if err != nil {
			t.Fatal(err)
		}
		byCreation = append(byCreation, row)
	}
	early := []foundation.EntityID{byCreation[1].Authority.Entity, byCreation[2].Authority.Entity}
	late := []foundation.EntityID{byCreation[0].Authority.Entity, byCreation[3].Authority.Entity}
	reserved := map[foundation.EntityID]struct{}{early[0]: {}, early[1]: {}}
	next := func(clock time.Time, skip map[foundation.EntityID]struct{}) EventCandidates {
		t.Helper()
		kv.exactKeys = nil
		var result EventCandidates
		var err error
		if skip == nil {
			result, err = index.ListEventCandidates(ctx, source, clock)
		} else {
			result, err = index.ListUnreservedEventCandidates(ctx, source, clock, skip)
		}
		if err != nil || result.Topology == nil || result.Revision == 0 {
			t.Fatalf("selected candidate page lacked valid control proof: %+v %v", result, err)
		}
		return result
	}
	expect := func(result EventCandidates, oldest time.Time, omitted int, ids []foundation.EntityID) {
		t.Helper()
		var actual []foundation.EntityID
		var expectedReads []string
		for _, row := range result.Records {
			actual = append(actual, row.Authority.Entity)
		}
		for _, id := range ids {
			expectedReads = append(expectedReads, store.recordKey(id))
		}
		if result.DeadlineRows != omitted+len(ids) || result.RecoveryRows != 0 || result.ReservedRows != omitted ||
			!result.OldestDue.Equal(oldest) || !slices.Equal(actual, ids) || !slices.Equal(kv.exactKeys, expectedReads) {
			t.Fatalf("deadlines=%d recovery=%d reserved=%d oldest=%s ids=%v keys=%v",
				result.DeadlineRows, result.RecoveryRows, result.ReservedRows, result.OldestDue, actual, kv.exactKeys)
		}
	}

	through := due.Add(5 * time.Second)
	expect(next(through, reserved), due, 2, nil)
	expect(next(through, reserved), due.Add(2*time.Second), 0, late)
	expect(next(through, nil), due, 0, early)

	// Use a fresh handle to prove that an empty due range is distinguishable
	// from a nonempty page with no remaining canonical reads.
	var err error
	index, err = store.EnsureEventDeadlineWorkIndex(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	expect(next(due.Add(-time.Nanosecond), reserved), time.Time{}, 0, nil)
}

func TestDeadlineIndexSelectiveReadPreservesReadyRecipientAndExpiredSourceFence(t *testing.T) {
	ctx := context.Background()
	kv := &deadlineIndexKV{Memory: authoritykv.NewMemory()}
	store, index, source, target := openDeadlineActors(t, kv)
	row := addTimer(t, store, source, createAt(t, store, source, 3))
	id, cutoff := row.Authority.Entity, row.Timers[0].At
	next := Timer{ID: "later", At: cutoff.Add(time.Minute), Command: entity.Command{
		Kind: entity.Move, Target: id, Vector: foundation.Vec2{X: 17},
	}}
	row, err := store.Commit(ctx, source, row, Update{State: row.State, Timers: append(row.Timers, next)})
	if err != nil {
		t.Fatal(err)
	}
	key, err := row.Timers[0].FiringKey()
	if err != nil {
		t.Fatal(err)
	}
	move := transfer(row, target, "selective-recover")
	move.Timers, move.Key, move.Effect = []Timer{next}, &key, &row.Timers[0].Command
	topology, err := store.TopologyState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.BeginDueTimerTransfer(ctx, source, row, move, cutoff, topology.Revision); err != nil {
		t.Fatal(err)
	}
	reserved := map[foundation.EntityID]struct{}{id: {}}
	kv.exactKeys = nil
	preparing, err := index.ListUnreservedEventCandidates(ctx, target, cutoff, reserved)
	if err != nil || preparing.RecoveryRows != 0 || preparing.ReservedRows != 0 || len(kv.exactKeys) != 0 {
		t.Fatalf("only the current owner may recover before Ready: %+v %v", preparing, err)
	}
	advance(t, store, target, id, move.ID, TargetReady)
	kv.exactKeys = nil
	suppressed, err := index.ListUnreservedEventCandidates(ctx, source, cutoff, reserved)
	if err != nil || suppressed.RecoveryRows != 1 || suppressed.ReservedRows != 1 || len(kv.exactKeys) != 0 {
		t.Fatalf("source reread an already reserved Ready record: %+v %v", suppressed, err)
	}

	// Model the committed effects of source lease expiry in the Memory
	// fixture: its member key is gone and its original lease proof persists.
	ok, err := kv.Transact(ctx, nil, []authoritykv.Write{
		{Key: store.memberKey(source.Node), Delete: true},
		{Key: store.leasedMemberKey(source.Node), Data: []byte(source.Incarnation)},
	})
	if err != nil || !ok {
		t.Fatalf("expire source fixture: %t %v", ok, err)
	}
	kv.exactKeys = nil
	if _, err := index.ListUnreservedEventCandidates(ctx, source, cutoff, reserved); !errors.Is(err, ErrNoMember) || len(kv.exactKeys) != 0 {
		t.Fatalf("fully suppressed page bypassed source membership check: %v", err)
	}
	ready, err := index.ListUnreservedEventCandidates(ctx, target, cutoff, nil)
	if err != nil || ready.RecoveryRows != 1 || ready.ReservedRows != 0 || len(ready.Records) != 1 ||
		ready.Records[0].Authority != row.Authority || ready.Records[0].Migration.Stage != TargetReady ||
		!slices.Equal(kv.exactKeys, []string{store.recordKey(id)}) {
		t.Fatalf("the target could not observe its own Ready recovery: %+v %v keys=%v", ready, err, kv.exactKeys)
	}
	advance(t, store, target, id, move.ID, Recovering)
	committed := advance(t, store, target, id, move.ID, Committed)
	if committed.Authority.Node != target.Node || committed.Fencing == row.Fencing {
		t.Fatal("lease expiry did not permit the fenced target ownership change")
	}
	kv.exactKeys = nil
	remaining, err := index.ListUnreservedEventCandidates(ctx, target, next.At, nil)
	if err != nil || remaining.DeadlineRows != 1 || remaining.RecoveryRows != 0 || len(remaining.Records) != 1 ||
		!remaining.Records[0].Timers[0].At.Equal(next.At) || !slices.Equal(kv.exactKeys, []string{store.recordKey(id)}) {
		t.Fatalf("remaining deadline was not selected after the Ready handoff: %+v %v", remaining, err)
	}
	if found, err := store.LookupReceipt(ctx, id, key); err != nil || !found {
		t.Fatalf("the original timer receipt did not survive: %t %v", found, err)
	}
}
