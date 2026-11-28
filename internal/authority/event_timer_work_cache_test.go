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
