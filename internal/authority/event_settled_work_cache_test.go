package authority

import (
	"context"
	"errors"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestEventSettledWorkSchemaOfflineAdmissionAndResume(t *testing.T) {
	ctx := context.Background()
	for _, initial := range []byte{0, workSchemaV1, workSchemaV2, workSchemaV3} {
		t.Run(string(rune('0'+initial)), func(t *testing.T) {
			kv := &timerBackfillKV{observedWorkKV: &observedWorkKV{Memory: authoritykv.NewMemory()}}
			store, err := New(kv, "event-settled-schema")
			if err != nil {
				t.Fatal(err)
			}
			member := testMember("one", "west", "prior")
			actor := memberIdentity(member)
			if err := store.AttachWithEventSettledWorkIndex(ctx, member, 0); !errors.Is(err, ErrEventSettledIndexNotReady) {
				t.Fatalf("premature V4 admission: %v", err)
			}
			switch initial {
			case workSchemaV1:
				_, err = store.EnsureWorkIndex(ctx)
			case workSchemaV2:
				_, err = store.EnsureRevisionedWorkIndex(ctx)
			case workSchemaV3:
				_, err = store.EnsureEventTimerWorkIndex(ctx, 0)
			}
			if err != nil {
				t.Fatal(err)
			}
			attach := func(member mesh.Member) error { return store.Attach(ctx, member) }
			if initial == workSchemaV3 {
				attach = func(member mesh.Member) error { return store.AttachWithEventTimerWorkIndex(ctx, member, 0) }
			}
			if err := attach(member); err != nil {
				t.Fatal(err)
			}
			if _, err := store.EnsureTopology(ctx, topologyBounds, topologyAssignments(10, member.Node)); err != nil {
				t.Fatal(err)
			}
			var records []Record
			for _, x := range []float64{2, 3, 4} {
				records = append(records, createAt(t, store, actor, x))
			}
			if _, err := store.EnsureEventSettledWorkIndex(ctx, 128); !errors.Is(err, ErrWorkIndexOnline) {
				t.Fatalf("online cutover: %v", err)
			}
			if err := store.Detach(ctx, actor); err != nil {
				t.Fatal(err)
			}
			if initial == workSchemaV3 {
				kv.cursors = nil
			}
			kv.before = func() {
				kv.after = func(ok bool, err error) (bool, error) {
					if !ok || err != nil {
						t.Fatalf("first backfill batch: %v %v", ok, err)
					}
					return false, authoritykv.ErrResultUnknown
				}
			}
			if _, err := store.EnsureEventSettledWorkIndex(ctx, 128); !errors.Is(err, authoritykv.ErrResultUnknown) {
				t.Fatalf("lost backfill acknowledgment: %v", err)
			}
			_, phase, err := store.workSchema(ctx)
			if err != nil || phase != workSchemaV4Rebuild {
				t.Fatalf("schema after incomplete cutover: %x, %v", phase, err)
			}
			member.Incarnation = "after"
			if err := attach(member); !errors.Is(err, ErrWorkIndexUpgrade) {
				t.Fatalf("prior admission during cutover: %v", err)
			}
			if err := store.AttachWithEventSettledWorkIndex(ctx, member, 0); !errors.Is(err, ErrWorkIndexUpgrade) {
				t.Fatalf("V4 admission during cutover: %v", err)
			}
			if _, err := store.EnsureEventTimerWorkIndex(ctx, 0); !errors.Is(err, ErrWorkIndexUpgrade) {
				t.Fatalf("V3 opened pending V4: %v", err)
			}
			index, err := store.EnsureEventSettledWorkIndex(ctx, 128)
			if err != nil || !index.revisioned || !index.timerRevisioned || !index.settledRevisioned || index.cacheRows != 128 {
				t.Fatalf("resume V4: %+v %v", index, err)
			}
			if len(kv.cursors) != 3 || kv.cursors[0] != "" || kv.cursors[1] != "" || kv.cursors[2] == "" {
				t.Fatalf("backfill did not scan bounded pages on retry: %v", kv.cursors)
			}
			for _, row := range records {
				marker, found, err := kv.Get(ctx, store.workKey(actor.Node, row.Authority.Entity))
				if err != nil || !found || marker.Revision <= row.Revision {
					t.Fatalf("backfilled marker for entity %d: %+v, %v", row.Authority.Entity, marker, err)
				}
			}
			for _, open := range []func() error{
				func() error { return store.Attach(ctx, member) },
				func() error { return store.AttachLeased(ctx, member, 1) },
				func() error { return store.AttachWithLegacyScan(ctx, member, 0) },
				func() error { return store.AttachWithEventTimerWorkIndex(ctx, member, 0) },
				func() error { _, err := store.EnsureWorkIndex(ctx); return err },
				func() error { _, err := store.EnsureRevisionedWorkIndex(ctx); return err },
				func() error { _, err := store.EnsureEventTimerWorkIndex(ctx, 0); return err },
			} {
				if err := open(); !errors.Is(err, ErrEventSettledIndexRequired) {
					t.Fatalf("prior mode opened published V4: %v", err)
				}
			}
			if err := store.AttachWithEventSettledWorkIndex(ctx, member, 0); err != nil {
				t.Fatal(err)
			}
			if _, err := store.EnsureEventSettledWorkIndex(ctx, 128); err != nil {
				t.Fatalf("reopening published V4: %v", err)
			}
		})
	}
}

func TestEventSettledWorkSchemaFencesPreparedV3Admission(t *testing.T) {
	ctx := context.Background()
	kv := &observedWorkKV{Memory: authoritykv.NewMemory()}
	store, err := New(kv, "event-settled-admission-race")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.EnsureEventTimerWorkIndex(ctx, 0); err != nil {
		t.Fatal(err)
	}
	// V3 already read its phase and built a member CAS when V4 opens.
	kv.before = func() {
		if _, err := store.EnsureEventSettledWorkIndex(ctx, 0); err != nil {
			t.Fatal(err)
		}
	}
	member := testMember("one", "west", "v3-prepared")
	if err := store.AttachWithEventTimerWorkIndex(ctx, member, 0); !errors.Is(err, ErrEventSettledIndexRequired) {
		t.Fatalf("prepared V3 admission survived cutover: %v", err)
	}
	if members, err := store.Members(ctx); err != nil || len(members) != 0 {
		t.Fatalf("V3 process registered: %v %v", members, err)
	}
}

func attachEventSettledIndex(t *testing.T, store *Store, actors ...*mesh.Identity) *WorkIndex {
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
	index, err := store.EnsureEventSettledWorkIndex(ctx, 16)
	if err != nil {
		t.Fatal(err)
	}
	for i, member := range members {
		member.Incarnation += "-v4"
		if err := store.AttachWithEventSettledWorkIndex(ctx, member, 0); err != nil {
			t.Fatal(err)
		}
		*actors[i] = memberIdentity(member)
	}
	return index
}

func TestEventSettledWorkCacheFollowsCanonicalWrites(t *testing.T) {
	ctx := context.Background()
	store, source, target := setupTopology(t, authoritykv.NewMemory())
	index := attachEventSettledIndex(t, store, &source, &target)
	row, err := store.Create(ctx, source, entity.Spec{Kind: "subject", Position: foundation.Vec2{X: 3},
		Components: map[string]entity.Component{"private": {Data: []byte("canonical")}}})
	if err != nil {
		t.Fatal(err)
	}
	id := row.Authority.Entity
	sample := func(actor mesh.Identity, stage Stage, cached, reused, timers int) Record {
		t.Helper()
		snapshot, proof, stats, err := index.ListForMarkerDeltaEventTick(ctx, actor)
		if err != nil || proof == nil || len(snapshot.Records) != 1 || stats.SettledRowsCached != cached ||
			stats.SettledRowsReused != reused || stats.TimerRowsCached != timers || (reused == 1 && stats.CanonicalValues != 0) {
			t.Fatalf("sample %s cached=%d reused=%d timers=%d: %+v, %v", stage, cached, reused, timers, stats, err)
		}
		result := snapshot.Records[0]
		actual := Active
		if result.Migration != nil {
			actual = result.Migration.Stage
		}
		if actual != stage {
			t.Fatalf("migration = %+v, expected %s", result.Migration, stage)
		}
		return result
	}
	sample(source, Active, 0, 0, 0)
	if _, _, stats, err := index.ListForTick(ctx, source, true); err != nil || stats.CanonicalValues != 0 {
		t.Fatalf("plain motion sampling lost its ordinary cold-row cache: %+v %v", stats, err)
	}
	move := transfer(row, target, "settled-cancel")
	if _, err := store.Begin(ctx, source, row, move); err != nil {
		t.Fatal(err)
	}
	sample(source, Preparing, 0, 0, 0)
	row = advance(t, store, source, id, move.ID, Aborted)
	sample(source, Aborted, 1, 0, 0)
	sample(source, Aborted, 1, 1, 0)
	move.ID = "settled-transfer"
	if _, err := store.Begin(ctx, source, row, move); err != nil {
		t.Fatal(err)
	}
	sample(source, Preparing, 0, 0, 0)
	for _, stage := range []Stage{Frozen, Transferring} {
		advance(t, store, source, id, move.ID, stage)
	}
	advance(t, store, target, id, move.ID, TargetReady)
	sample(target, TargetReady, 0, 0, 0)
	advance(t, store, source, id, move.ID, Committed)
	committed := sample(target, Committed, 1, 0, 0)
	committed.State.Components["private"].Data[0] = 'x'
	committed.Migration.Destination.Components["private"].Data[0] = 'x'
	committed.Migration.Stage = Recovering
	warm := sample(target, Committed, 1, 1, 0)
	if string(warm.State.Components["private"].Data) != "canonical" ||
		string(warm.Migration.Destination.Components["private"].Data) != "canonical" {
		t.Fatalf("caller mutated retained snapshots: %+v", warm)
	}

	for _, forMotion := range []bool{false, true} {
		snapshot, _, stats, err := index.ListForTick(ctx, target, forMotion)
		if err != nil || len(snapshot.Records) != 1 || stats.SettledRowsCached != 0 || stats.SettledRowsReused != 0 || stats.CanonicalRequests == 0 {
			t.Fatalf("plain sampling reused an event proof for motion=%t: %+v %v", forMotion, stats, err)
		}
		sample(target, Committed, 1, 0, 0)
	}
	row = advance(t, store, target, id, move.ID, Forwarding)
	if observed := sample(target, Forwarding, 1, 0, 0); observed.Revision != row.Revision {
		t.Fatalf("cache hid forwarding revision: %d != %d", observed.Revision, row.Revision)
	}
	sample(target, Forwarding, 1, 1, 0)
	live, err := entity.Restore(row.State)
	if err != nil {
		t.Fatal(err)
	}
	if err := live.Apply(entity.Command{Target: id, Kind: entity.SetComponent, Key: "private",
		Component: entity.Component{Data: []byte("modified")}}); err != nil {
		t.Fatal(err)
	}
	row, err = store.Commit(ctx, target, row, Update{State: live.Snapshot()})
	if err != nil {
		t.Fatal(err)
	}
	if observed := sample(target, Forwarding, 1, 0, 0); observed.Revision != row.Revision ||
		string(observed.State.Components["private"].Data) != "modified" {
		t.Fatalf("cache hid a private update: %+v", observed)
	}
	sample(target, Forwarding, 1, 1, 0)
	timer := Timer{ID: "next", At: time.Unix(2_000, 0).UTC(), Command: entity.Command{Target: id, Kind: entity.SetVelocity}}
	row, err = store.Commit(ctx, target, row, Update{State: row.State, Timers: []Timer{timer}})
	if err != nil {
		t.Fatal(err)
	}
	if observed := sample(target, Forwarding, 0, 0, 1); observed.Revision != row.Revision || len(observed.Timers) != 1 {
		t.Fatalf("cache hid timer install: %+v", observed)
	}
	row, err = store.Commit(ctx, target, row, Update{State: row.State})
	if err != nil {
		t.Fatal(err)
	}
	if observed := sample(target, Forwarding, 1, 0, 0); observed.Revision != row.Revision || len(observed.Timers) != 0 {
		t.Fatalf("cache hid timer cancellation: %+v", observed)
	}
	sample(target, Forwarding, 1, 1, 0)
	member, err := store.Member(ctx, target.Node)
	if err != nil {
		t.Fatal(err)
	}
	member.Incarnation += "-restart"
	if err := store.AttachWithEventSettledWorkIndex(ctx, member, 0); err != nil {
		t.Fatal(err)
	}
	target = memberIdentity(member)
	sample(target, Forwarding, 0, 0, 0)
	recovered, err := store.Recover(ctx, target, id)
	if err != nil || recovered.Authority.Epoch <= row.Authority.Epoch || recovered.Fencing == row.Fencing {
		t.Fatalf("owner epoch did not advance: %+v %v", recovered, err)
	}
	if observed := sample(target, Forwarding, 1, 0, 0); observed.Revision != recovered.Revision || observed.Fencing != recovered.Fencing {
		t.Fatalf("cache hid a new owner incarnation: %+v", observed)
	}
	sample(target, Forwarding, 1, 1, 0)
	if _, err := store.Commit(ctx, target, recovered, Update{State: recovered.State, Deleted: true}); err != nil {
		t.Fatal(err)
	}
	tombstone, _, stats, err := index.ListForMarkerDeltaEventTick(ctx, target)
	if err != nil || len(tombstone.Indexed) != 0 || stats.SettledRowsReused != 0 {
		t.Fatalf("target still indexes the deleted cached row: %+v %+v %v", tombstone, stats, err)
	}
	leaving, _, _, err := index.ListForMarkerDeltaEventTick(ctx, source)
	if err != nil || len(leaving.Indexed) != 0 {
		t.Fatalf("original owner retained migrated entity: %v %v", leaving.Indexed, err)
	}
}
