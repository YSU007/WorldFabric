package authority

import (
	"context"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func attachEventTimerIndex(t *testing.T, store *Store, actors ...*mesh.Identity) *WorkIndex {
	t.Helper()
	ctx := context.Background()
	members := make([]mesh.Member, len(actors))
	for i, actor := range actors {
		member, err := store.Member(ctx, actor.Node)
		if err != nil {
			t.Fatal(err)
		}
		members[i] = member
		if err := store.Detach(ctx, *actor); err != nil {
			t.Fatal(err)
		}
	}
	index, err := store.EnsureEventTimerWorkIndex(ctx, 16)
	if err != nil {
		t.Fatal(err)
	}
	for i, member := range members {
		member.Incarnation += "-v3"
		if err := store.AttachWithEventTimerWorkIndex(ctx, member, 0); err != nil {
			t.Fatal(err)
		}
		*actors[i] = memberIdentity(member)
	}
	return index
}

func TestEventTimerWorkCacheCoherentWithMarkerRevision(t *testing.T) {
	ctx := context.Background()
	store, _, actor, wrapped := tickWorkFixture(t, true)
	kv := &recordedEventMarkerReads{recordedTickWorkReads: wrapped}
	store.kv = kv
	index := attachEventTimerIndex(t, store, &actor)
	row := createAt(t, store, actor, 2)
	id := row.Authority.Entity
	cutoff := time.Unix(1000, 0).UTC()
	future := Timer{ID: "arrival", At: cutoff.Add(time.Minute), Command: entity.Command{
		Target: id, Kind: entity.SetComponent, Key: "arrived", Component: entity.Component{Data: []byte("payload")},
	}}
	writeTimers := func(timers ...Timer) {
		t.Helper()
		var err error
		row, err = store.Commit(ctx, actor, row, Update{State: row.State, Timers: timers})
		if err != nil {
			t.Fatal(err)
		}
	}
	read := func() (WorkSnapshot, WorkTickSampleStats) {
		t.Helper()
		snapshot, proof, stats, err := index.ListForMarkerDeltaEventTick(ctx, actor)
		if err != nil || proof == nil || len(snapshot.Records) != 1 {
			t.Fatalf("sample: rows=%d, proof=%t, stats=%+v, err=%v", len(snapshot.Records), proof != nil, stats, err)
		}
		return snapshot, stats
	}
	writeTimers(future)
	first, stats := read()
	if stats.CanonicalRequestedKeys == 0 || stats.TimerRowsCached != 1 || stats.TimerRowsReused != 0 {
		t.Fatalf("first timer observation was not obtained from storage: %+v", stats)
	}
	first.Records[0].Timers[0].Command.Component.Data[0] = 'X'
	warm, stats := read()
	if stats.CanonicalRequestedKeys != 0 || stats.TimerRowsReused != 1 ||
		string(warm.Records[0].Timers[0].Command.Component.Data) != "payload" || warm.Records[0].HasDueTimer(cutoff) {
		t.Fatalf("warm timer escaped snapshot ownership or lost its deadline: %+v", stats)
	}

	// A timer may be rescheduled without changing State.Version. Run the write
	// after the count and marker delta were obtained in one linearizable read.
	due := future
	due.At = cutoff
	kv.afterDelta = func() { writeTimers(due) }
	asOf, stats := read()
	if stats.TimerRowsReused != 1 || asOf.Revision >= row.Revision || asOf.Records[0].HasDueTimer(cutoff) {
		t.Fatalf("sample crossed its marker horizon: sample=%d row=%d stats=%+v", asOf.Revision, row.Revision, stats)
	}
	rescheduled, stats := read()
	if stats.CanonicalRequestedKeys == 0 || stats.TimerRowsReused != 0 ||
		rescheduled.Records[0].Revision != row.Revision || !rescheduled.Records[0].HasDueTimer(cutoff) {
		t.Fatalf("rescheduled timer still had the previous deadline: %+v", stats)
	}
	writeTimers()
	canceled, stats := read()
	if len(canceled.Records[0].Timers) != 0 || stats.TimerRowsCached != 0 || stats.TimerRowsReused != 0 {
		t.Fatalf("canceled timer remained in the cached snapshot: %+v", stats)
	}
}

func TestEventTimerWorkCacheTracksMotionStopAndTerminalHandoff(t *testing.T) {
	ctx := context.Background()
	store, target, source := setupTopology(t, authoritykv.NewMemory())
	index := attachEventTimerIndex(t, store, &target, &source)
	now := time.Unix(1000, 0).UTC()
	start, err := store.Create(ctx, source, entity.Spec{
		Kind: "mover", Position: foundation.Vec2{X: 19}, Velocity: foundation.Vec2{X: 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	id := start.Authority.Entity
	withTimer := []Timer{{ID: "arrival", At: now.Add(time.Minute), Command: entity.Command{
		Target: id, Kind: entity.SetComponent, Key: "landed", Component: entity.Component{Data: []byte("yes")},
	}}}
	beforeStop, err := store.Commit(ctx, source, start, Update{State: start.State, Timers: withTimer})
	if err != nil {
		t.Fatal(err)
	}
	read := func(actor mesh.Identity) (WorkSnapshot, WorkTickSampleStats) {
		t.Helper()
		snapshot, _, stats, err := index.ListForMarkerDeltaEventTick(ctx, actor)
		if err != nil {
			t.Fatal(err)
		}
		return snapshot, stats
	}
	if _, stats := read(source); stats.TimerRowsCached != 0 {
		t.Fatalf("moving row entered the timer cache: %+v", stats)
	}
	writer, err := store.PrepareMotion(ctx, source)
	if err != nil {
		t.Fatal(err)
	}
	// The ordinary bulk-write stop branch is an independent canonical writer.
	captured := store.captureMotion(beforeStop, store.recordKey(id))
	stopped, err := writer.Commit(ctx, []Record{captured}, now, time.Second)
	if err != nil || stopped[0].State.Velocity != (foundation.Vec2{}) {
		t.Fatalf("edge stop: %+v, %v", stopped, err)
	}
	if _, stats := read(source); stats.TimerRowsCached != 1 {
		t.Fatalf("motion stop did not refresh the marker: %+v", stats)
	}
	if _, stats := read(source); stats.TimerRowsReused != 1 {
		t.Fatalf("stopped row was reread: %+v", stats)
	}

	request := Migration{ID: "timer-cached-handoff", Target: target, TargetCell: "west", GeometryVersion: 1,
		Destination: moving(stopped[0].State, 8)}
	if _, err := store.Begin(ctx, source, stopped[0], request); err != nil {
		t.Fatal(err)
	}
	frozen, stats := read(source)
	if len(frozen.Records) != 1 || frozen.Records[0].Migration.Stage != Preparing ||
		stats.TimerRowsCached != 0 || stats.TimerRowsReused != 0 {
		t.Fatalf("old warm owner hid in-flight handoff: %+v", stats)
	}
	advance(t, store, source, id, request.ID, Frozen)
	advance(t, store, source, id, request.ID, Transferring)
	advance(t, store, target, id, request.ID, TargetReady)
	incoming, stats := read(target)
	if len(incoming.Records) != 1 || incoming.Records[0].Authority.Node != source.Node || stats.TimerRowsCached != 0 {
		t.Fatalf("incoming handoff was cached as a real owner: %+v", stats)
	}
	advance(t, store, source, id, request.ID, Committed)
	joined, stats := read(target)
	if len(joined.Records) != 1 || joined.Records[0].Authority.Node != target.Node || stats.TimerRowsCached != 1 {
		t.Fatalf("committed owner failed to publish a reusable marker: %+v", stats)
	}
	joined.Records[0].Migration.Timers[0].Command.Component.Data[0] = 'X'
	warm, stats := read(target)
	if stats.TimerRowsReused != 1 || string(warm.Records[0].Migration.Timers[0].Command.Component.Data) != "yes" {
		t.Fatalf("retained migration is missing or shares timer storage: %+v", stats)
	}
	leaving, _ := read(source)
	if len(leaving.Indexed) != 0 {
		t.Fatalf("source still indexes authority after handoff: %v", leaving.Indexed)
	}
}

func TestEventTimerSampleCountsExactStationarySettledOwnerRows(t *testing.T) {
	ctx := context.Background()
	store, source, target := setupTopology(t, authoritykv.NewMemory())
	index := attachEventTimerIndex(t, store, &source, &target)
	start := createAt(t, store, source, 3)
	id := start.Authority.Entity
	assertSample := func(actor mesh.Identity, wantStage Stage, wantCount int) {
		t.Helper()
		snapshot, proof, stats, err := index.ListForMarkerDeltaEventTick(ctx, actor)
		if err != nil || proof == nil || len(snapshot.Records) != 1 || snapshot.Records[0].Authority.Entity != id ||
			stats.CanonicalSettledStationaryRows != wantCount || stats.CanonicalValues == 0 {
			t.Fatalf("owner=%s stage=%s want=%d rows=%+v stats=%+v error=%v", actor.Node, wantStage, wantCount, snapshot.Records, stats, err)
		}
		if migration := snapshot.Records[0].Migration; (migration == nil && wantStage != Active) ||
			(migration != nil && migration.Stage != wantStage) {
			t.Fatalf("unexpected migration at %s: %+v", actor.Node, migration)
		}
	}
	assertSample(source, Active, 0)
	move := transfer(start, target, "settled-abort")
	if _, err := store.Begin(ctx, source, start, move); err != nil {
		t.Fatal(err)
	}
	assertSample(source, Preparing, 0)
	start = advance(t, store, source, id, move.ID, Aborted)
	assertSample(source, Aborted, 1)
	move.ID = "settled-sampling"
	if _, err := store.Begin(ctx, source, start, move); err != nil {
		t.Fatal(err)
	}
	for _, stage := range []Stage{Frozen, Transferring} {
		advance(t, store, source, id, move.ID, stage)
	}
	advance(t, store, target, id, move.ID, TargetReady)
	assertSample(target, TargetReady, 0)
	advance(t, store, source, id, move.ID, Committed)
	assertSample(target, Committed, 1)
	row := advance(t, store, target, id, move.ID, Forwarding)
	assertSample(target, Forwarding, 1)
	assertSample(target, Forwarding, 1)

	if _, _, stats, err := index.ListForFusedEventPoll(ctx, target); err != nil || stats.CanonicalSettledStationaryRows != 0 {
		t.Fatalf("unconfigured sampling observed settled rows: stats=%+v err=%v", stats, err)
	}
	timer := Timer{ID: "later", At: time.Unix(2_000, 0).UTC(),
		Command: entity.Command{Target: id, Kind: entity.SetVelocity}}
	row, err := store.Commit(ctx, target, row, Update{State: row.State, Timers: []Timer{timer}})
	if err != nil {
		t.Fatal(err)
	}
	assertSample(target, Forwarding, 0)
	moving, err := entity.Restore(row.State)
	if err != nil {
		t.Fatal(err)
	}
	if err := moving.Apply(entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 1}}); err != nil {
		t.Fatal(err)
	}
	row, err = store.Commit(ctx, target, row, Update{State: moving.Snapshot()})
	if err != nil {
		t.Fatal(err)
	}
	assertSample(target, Forwarding, 0)
	if err := moving.Apply(entity.Command{Target: id, Kind: entity.SetVelocity}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit(ctx, target, row, Update{State: moving.Snapshot()}); err != nil {
		t.Fatal(err)
	}
	assertSample(target, Forwarding, 1)
	member, err := store.Member(ctx, target.Node)
	if err != nil {
		t.Fatal(err)
	}
	member.Incarnation += "-restart"
	if err := store.AttachWithEventTimerWorkIndex(ctx, member, 0); err != nil {
		t.Fatal(err)
	}
	assertSample(memberIdentity(member), Forwarding, 0)
}
