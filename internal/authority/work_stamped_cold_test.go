package authority

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestStampedColdLayoutRequiresCurrentStampAndMatchingIncarnation(t *testing.T) {
	ctx := context.Background()
	const cold = 1026
	store, index, backend, actor, target := rosterStampFixture(t)
	index.EnableShardedColdRoster()
	member, err := store.Member(ctx, actor.Node)
	if err != nil {
		t.Fatal(err)
	}
	first := createRosterCacheRow(t, store, actor, "first")
	for range cold - 1 {
		createRosterCacheRow(t, store, actor, "background")
	}
	active := createMover(t, store, actor, 2)
	var scratch WorkTickScratch
	scratch.EnableStampedColdReuse()
	read := func() (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats) {
		t.Helper()
		rows, proof, stats, err := index.ListForCompactMotionWorkerTickInto(ctx, member, true, &scratch)
		if err != nil || proof == nil {
			t.Fatalf("inventory proof failed: %+v %v", stats, err)
		}
		return rows, proof, stats
	}
	firstSample, _, _ := read()
	if firstSample.StampedColdLayout() != nil {
		t.Fatal("an unproved full scan created a reusable layout")
	}
	read() // Initializes immutable shards after the roster is stamped.
	warm, _, _ := read()
	layout := warm.StampedColdLayout()
	if layout == nil {
		t.Fatal("complete stamped cache did not retain the cold layout")
	}
	next, proof, stats := read()
	if next.StampedColdLayout() != layout || stats.StampedColdRowsReused != cold ||
		stats.MarkerRosterStampProofs != 1 || len(next.Records) != cold+1 ||
		next.Records[0].Revision != first.Revision || next.Records[cold].Authority != active.Authority ||
		!next.Records[cold].BeforeMotion(time.Now()) {
		t.Fatalf("cold reuse omitted required work or current stamp: %+v", stats)
	}
	if start, end := next.NextPreMotionSpan(0); start != cold || end != len(next.Records) {
		t.Fatalf("normal cached sample classified span [%d, %d)", start, end)
	}
	if _, writer, err := proof.Topology(ctx, true); err != nil || writer == nil {
		t.Fatalf("reused cold rows bypassed topology/writer proof: %v", err)
	}
	view, err := next.PublicViewAt(0)
	if err != nil || string(view.Components["public"]) != "first" {
		t.Fatalf("reused cold row lost its public components: %+v %v", view, err)
	}
	view.Components["public"][0] = 'X'
	again, err := next.PublicViewAt(0)
	if err != nil || string(again.Components["public"]) != "first" {
		t.Fatal("the detached public view aliases the immutable cold plan")
	}
	// Materialized work may be replaced by an acknowledged cold start.
	changed := next.Records[0]
	changed.Revision++
	if layout.SameStampedColdRow(0, &changed) {
		t.Fatal("a newer input would be skipped by sparse projection")
	}
	// A restored older revision is not entitled to the in-memory layout.
	backend.exactOverride = &authoritykv.IdentifiedSnapshot{Revision: next.Revision - 1, ClusterID: testStickyCluster}
	if _, proof, stats, err := index.ListForCompactMotionWorkerTickInto(ctx, member, true, &scratch); !errors.Is(err, ErrWorkIndexSchema) ||
		proof != nil || stats.StampedColdRowsReused != 0 {
		t.Fatalf("an older backend captured the scratch layout: %+v %v", stats, err)
	}
	backend.exactOverride = nil
	stopped := active.State
	if err := stopped.ApplyKinematics(entity.Command{Target: active.Authority.Entity, Kind: entity.SetVelocity}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit(ctx, actor, active, Update{State: stopped}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit(ctx, actor, first, Update{State: first.State, Deleted: true}); err != nil {
		t.Fatal(err)
	}
	updated, _, missed := read()
	if missed.StampedColdRowsReused != 0 || updated.StampedColdLayout() == layout ||
		slices.Contains(updated.Indexed, first.Authority.Entity) || updated.Records[len(updated.Records)-1].State.Velocity != (foundation.Vec2{}) {
		t.Fatal("the stale stamped layout survived stop/departure")
	}
	read()
	stable, _, _ := read()
	if stable.StampedColdLayout() == nil {
		t.Fatal("updated cold roster did not converge")
	}
	item, err := store.GetActive(ctx, stable.Indexed[0])
	if err != nil {
		t.Fatal(err)
	}
	migration := Migration{ID: OffloadMigrationID("reused-cold"), Target: target, TargetCell: "east",
		GeometryVersion: 1, Destination: item.State}
	if _, err := store.Begin(ctx, actor, item, migration); err != nil {
		t.Fatal(err)
	}
	id := item.Authority.Entity
	advance(t, store, actor, id, migration.ID, Frozen)
	advance(t, store, actor, id, migration.ID, Transferring)
	advance(t, store, target, id, migration.ID, TargetReady)
	inFlight, _, _ := read()
	readySeen := false
	for start, end := inFlight.NextPreMotionSpan(0); start < end; start, end = inFlight.NextPreMotionSpan(end) {
		if slices.ContainsFunc(inFlight.Records[start:end], func(row Record) bool {
			return row.Authority.Entity == id && row.Migration != nil && row.Migration.Stage == TargetReady
		}) {
			readySeen = true
			break
		}
	}
	if !readySeen {
		t.Fatal("a previously cold row became ready for handoff but vanished from classification")
	}
	advance(t, store, actor, id, migration.ID, Committing)
	advance(t, store, target, id, migration.ID, Committed)
	departed, _, stats := read()
	if stats.StampedColdRowsReused != 0 || slices.Contains(departed.Indexed, id) {
		t.Fatal("the old cold layout retained a handed-off authority")
	}
	read()
	read()
	if err := store.Detach(ctx, actor); err != nil {
		t.Fatal(err)
	}
	member.Incarnation = "replacement"
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	recovery, proof, stats := read()
	if stats.StampedColdRowsReused != 0 || recovery.StampedColdLayout() != nil ||
		recovery.Records[0].Authority.Incarnation != actor.Incarnation || recovery.Records[0].State.Components == nil {
		t.Fatal("member replacement did not retain full old-incarnation recovery candidates")
	}
	if start, end := recovery.NextPreMotionSpan(0); start != 0 || end != len(recovery.Records) {
		t.Fatalf("replacement classified recovery span [%d, %d)", start, end)
	}
	if _, writer, err := proof.Topology(ctx, true); err != nil || writer == nil {
		t.Fatalf("replacement did not establish its own current writer: %v", err)
	}
	if _, err := store.Commit(ctx, actor, active, Update{State: stopped}); !errors.Is(err, ErrFenced) {
		t.Fatalf("old incarnation write was not fenced: %v", err)
	}
}

func BenchmarkStampedColdLayout125k(b *testing.B) {
	const count, active = 125_000, 1250
	owner := mesh.Authority{Node: "world", Incarnation: "one", Cell: "west"}
	top := &WorkTickTopology{actor: mesh.Identity{Node: owner.Node, Incarnation: owner.Incarnation}, scalarColdCell: owner.Cell}
	index := &WorkIndex{revisioned: true}
	sealed := eventMarkerRead{rosterStamped: true, rows: make([]eventWorkMarker, count)}
	ids := make([]foundation.EntityID, count)
	old := &workCache{node: owner.Node, rowLimit: mesh.MaxWorkCacheRows, clusterID: 1, incarnation: owner.Incarnation, shards: &coldWorkShards{}}
	for i := range count {
		id := foundation.EntityID(i*2 + 1)
		ids[i], sealed.rows[i] = id, eventWorkMarker{id: id, revision: 1}
		if i >= active {
			row := Record{Authority: owner, State: entity.Snapshot{ID: id}, Revision: 1}
			row.Authority.Entity = id
			if !old.remember(id, cachedWorkRow{record: row, size: 300, marker: 1}) {
				b.Fatal("fixture exceeds cold cache bounds")
			}
		}
	}
	makeCache := func() *workCache {
		return &workCache{node: owner.Node, revision: 3, rowLimit: old.rowLimit, clusterID: old.clusterID,
			incarnation: old.incarnation, shards: &coldWorkShards{}}
	}
	for _, name := range []string{"baseline", "stamped", "rebuild", "ack", "ack_rebuild"} {
		b.Run(name, func(b *testing.B) {
			var scratch WorkTickScratch
			var stats WorkTickSampleStats
			sample := WorkSnapshot{Indexed: ids, Records: scratch.sampleRecords(count, count)}
			misses, _ := index.reuseCachedWorkRows(&sample, old, makeCache(), workMarkerRevisions{roster: sealed.rows}, true, top, &stats)
			layout := buildStampedColdLayout(&sample, old.shards, misses)
			scratch.stampedCold = &stampedColdPlan{layout: layout, markers: sealed.rows, shards: old.shards, cell: owner.Cell}
			ack, advanced := sealed, *old
			if name == "ack" || name == "ack_rebuild" {
				ack.rows = slices.Clone(sealed.rows)
				for i := range 28 {
					ack.rows[i].revision = 2
				}
				ack.coldAck = &stampedColdAck{previous: &sealed.rows[0], layout: layout.token, stamp: 2}
				advanced.revision, advanced.coldAck = 2, ack.coldAck
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				sample := WorkSnapshot{Indexed: ids}
				next := makeCache()
				if name == "stamped" || name == "ack" {
					found, missed, _ := scratch.reuseStampedCold(&sample, ack, &advanced, next, owner.Cell, count, &stats)
					if found != layout || len(missed) != active {
						b.Fatal("stamped sample lost a cold row or an exact candidate")
					}
				} else {
					sample.Records = scratch.sampleRecords(count, count)
					missed, _ := index.reuseCachedWorkRows(&sample, &advanced, next, workMarkerRevisions{roster: ack.rows}, true, top, &stats)
					if len(missed) != active {
						b.Fatal("baseline sample lost an exact candidate")
					}
					if (name == "rebuild" || name == "ack_rebuild") && buildStampedColdLayout(&sample, advanced.shards, missed) == nil {
						b.Fatal("a matching replacement stamp could not establish a new layout")
					}
				}
				if next.shards.count != count-active || next.shards.admitted != 0 || sample.Records[count-1].Revision != 1 {
					b.Fatal("stationary coverage changed")
				}
				scratch.Reset()
			}
		})
	}
}
