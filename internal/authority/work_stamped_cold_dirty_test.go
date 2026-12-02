package authority

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestStampedColdDirtySuccessiveActivationsMatchCanonicalSample(t *testing.T) {
	ctx := context.Background()
	store, index, _, actor := rosterAckFixture(t)
	index.EnableShardedColdRoster()
	_, first := createColdVelocityUnit(t, store, actor)
	_, second := createColdVelocityUnit(t, store, actor)
	for range 1024 {
		createRosterCacheRow(t, store, actor, "stationary")
	}
	member, err := store.Member(ctx, actor.Node)
	if err != nil {
		t.Fatal(err)
	}
	var scratch WorkTickScratch
	scratch.EnableStampedColdReuse()
	read := func(scratch *WorkTickScratch) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats) {
		t.Helper()
		work, proof, stats, err := index.ListForCompactMotionWorkerTickInto(ctx, member, true, scratch)
		if err != nil {
			t.Fatal(err)
		}
		return work, proof, stats
	}
	read(&scratch)
	read(&scratch)
	current, proof, _ := read(&scratch)
	original := current.StampedColdLayout()
	for i, input := range []MotionVelocityInput{first, second} {
		before := current.StampedColdLayout()
		previousPublication := current.StampedColdPublication()
		if before == nil || before.entry(i) == nil {
			t.Fatal("missing old admitted slot")
		}
		_, writer, err := proof.Topology(ctx, true)
		if err != nil || writer == nil {
			t.Fatalf("failed to acquire fenced motion writer: %v", err)
		}
		if _, applied, err := proof.TryCommitColdVelocities(ctx, actor, member.Cell, writer.TopologyRevision(),
			[]MotionVelocityInput{input}); !applied || err != nil {
			t.Fatalf("cold activation failed: %t, %v", applied, err)
		}
		proof.PublishRosterAcknowledgements(writer)
		scratch.Reset()
		var stats WorkTickSampleStats
		current, proof, stats = read(&scratch)
		child, record := current.StampedColdLayout(), current.Records[i]
		publication := current.StampedColdPublication()
		if !publication.Follows(previousPublication) {
			t.Fatal("same indexed keyset and controls did not prove a direct successor")
		}
		for _, changedFence := range []stampedColdScratchFence{
			{cluster: publication.fence.cluster + 1, member: publication.fence.member, topology: publication.fence.topology},
			{cluster: publication.fence.cluster, member: publication.fence.member + 1, topology: publication.fence.topology},
			{cluster: publication.fence.cluster, member: publication.fence.member, topology: publication.fence.topology + 1},
			{},
		} {
			changed := current
			changed.scratchFence = changedFence
			if changed.StampedColdPublication().Follows(previousPublication) || changed.StampedColdPublication().Follows(publication) {
				t.Fatal("a changed or missing control was accepted as a publication continuation")
			}
		}
		if !stats.stampedColdDirtyReused || child == nil || child.token == before.token ||
			child.entry(i) != nil || original.entry(i) == nil || record.State.Velocity != input.Command.Vector ||
			child.SameStampedColdRow(i, &record) || len(child.misses) != i+1 {
			t.Fatalf("inconsistent child layout after activation %d: %+v", i, stats)
		}
		untouched := len(child.pages) - 1
		if &child.pages[untouched][0] != &before.pages[untouched][0] {
			t.Fatal("unaffected entry page was copied")
		}
	}
	canonical, _, _ := read(nil)
	if !slices.Equal(current.Indexed, canonical.Indexed) || current.Revision != canonical.Revision {
		t.Fatal("canonical roster differs from the trimmed roster")
	}
	for i, id := range current.Indexed {
		a, b := current.Records[i], canonical.Records[i]
		left, leftErr := current.PublicViewAt(i)
		right, rightErr := canonical.PublicViewAt(i)
		if leftErr != nil || rightErr != nil || !reflect.DeepEqual(left, right) ||
			a.Authority != b.Authority || a.Revision != b.Revision || a.State.Velocity != b.State.Velocity {
			t.Fatalf("sample differs for %d: %v, %v", id, leftErr, rightErr)
		}
	}
}

func stampedColdTestCache(t testing.TB, ids []foundation.EntityID, active int,
) (eventMarkerRead, *workCache, *WorkTickTopology) {
	t.Helper()
	owner := mesh.Authority{Node: "world", Incarnation: "one", Cell: "west"}
	top := &WorkTickTopology{actor: mesh.Identity{Node: owner.Node, Incarnation: owner.Incarnation}, scalarColdCell: owner.Cell}
	sealed := eventMarkerRead{rosterStamped: true, rows: make([]eventWorkMarker, len(ids))}
	old := &workCache{node: owner.Node, revision: 1, rowLimit: mesh.MaxWorkCacheRows, clusterID: 1, incarnation: owner.Incarnation, shards: &coldWorkShards{}}
	for i, id := range ids {
		sealed.rows[i] = eventWorkMarker{id: id, revision: 1}
		if i < active {
			continue
		}
		row := Record{Authority: owner, State: entity.Snapshot{ID: id}, Revision: 1}
		row.Authority.Entity = id
		if !old.remember(id, cachedWorkRow{record: row, size: 300, marker: 1}) {
			t.Fatal("fixture exceeds cold cache bounds")
		}
	}
	return sealed, old, top
}

func TestTrimStampedColdEnforcesRealCopyCost(t *testing.T) {
	const extra = maxStampedColdCopiedRows + 1
	ids := make([]foundation.EntityID, 0, extra+maxStampedColdDirtyShards+1)
	for id, remaining := foundation.EntityID(1), extra; remaining > 0; id++ {
		if coldWorkShard(id) == 0 {
			ids = append(ids, id)
			remaining--
		}
	}
	for id, shard := ids[len(ids)-1]+1, 1; shard <= maxStampedColdDirtyShards+1; id++ {
		if coldWorkShard(id) == shard {
			ids = append(ids, id)
			shard++
		}
	}
	markers, old, top := stampedColdTestCache(t, ids, 0)
	newCache := func() *workCache {
		return &workCache{node: old.node, revision: 3, rowLimit: old.rowLimit, clusterID: old.clusterID,
			incarnation: old.incarnation, shards: &coldWorkShards{}}
	}
	index := &WorkIndex{revisioned: true}
	var stats WorkTickSampleStats
	work := WorkSnapshot{Indexed: ids, Records: make([]Record, len(ids))}
	exact, _ := index.reuseCachedWorkRows(&work, old, newCache(), workMarkerRevisions{roster: markers.rows}, true, top, &stats)
	layout := buildStampedColdLayout(&work, old.shards, exact)
	if layout == nil {
		t.Fatal("missing test layout")
	}
	for _, tc := range []struct {
		name  string
		slots []int
		want  bool
	}{
		{name: "one oversized bucket", slots: []int{0}},
		{name: "five buckets", slots: []int{extra, extra + 1, extra + 2, extra + 3, extra + 4}},
		{name: "too many entries", slots: []int{0, 1, 2, 3, 4, 5, 6, 7, 8}},
		{name: "duplicate", slots: []int{extra, extra}},
		{name: "unordered", slots: []int{extra + 1, extra}},
		{name: "last possible four affordable buckets", slots: []int{extra, extra + 1, extra + 2, extra + 3}, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			next, stats := newCache(), WorkTickSampleStats{}
			rows := slices.Clone(markers.rows)
			var dirty []stampedColdChange
			for _, slot := range tc.slots {
				rows[slot].revision = 2
				dirty = append(dirty, stampedColdChange{index: slot, id: ids[slot], revision: 2})
			}
			child, got := trimStampedCold(layout, dirty, markers.rows, rows, old, next, &stats)
			if got != tc.want || (child != nil) != got {
				t.Fatalf("trim=%v expected %v", got, tc.want)
			}
			if !got {
				if next.shards.count != 0 || next.shards.copied != 0 || next.bytes != 0 {
					t.Fatal("refused copy modified the successor")
				}
				return
			}
			if old.shards.count != len(ids) || next.shards.count != len(ids)-len(dirty) || next.shards.admitted != 0 ||
				next.shards.copied != len(dirty) || next.bytes != old.bytes-len(dirty)*300 {
				t.Fatal("trim did not preserve row, admission and byte accounting")
			}
			for _, change := range dirty {
				if child.entry(change.index) != nil || next.shards.ref(change.id) != nil ||
					layout.entry(change.index) == nil || old.shards.ref(change.id) == nil || next.shards.encodedBytes[coldWorkShard(change.id)] != 0 {
					t.Fatal("trim did not detach and delete only the exact key")
				}
			}
		})
	}
}

func TestCompactBaseHintsReadFormerColdKeysPhysically(t *testing.T) {
	const hot, dirty = "base/hot", "base/dirty"
	ctx := context.Background()
	w := &WorkIndex{store: &Store{motionPages: &motionPageStore{basePrefix: "base/"}}}
	old, next := &compactBaseHints{}, &compactBaseHints{}
	old.remember(authoritykv.Value{Key: hot, Revision: 10, Data: []byte("hot")}, nil)
	old.remember(authoritykv.Value{Key: dirty, Revision: 10, Data: []byte("stale")}, nil)
	var stats WorkTickSampleStats
	backend := compactHintReadFunc(func(context.Context, []authoritykv.ExactRevisionHint) (authoritykv.RevisionExactSnapshot, error) {
		t.Fatal("a batch containing a formerly cold slot used revision hints")
		return authoritykv.RevisionExactSnapshot{}, nil
	})
	read := w.compactBaseRead(backend, func(_ context.Context, keys []string) ([]authoritykv.Value, error) {
		if !slices.Equal(keys, []string{hot, dirty}) {
			t.Fatalf("unexpected keys: %v", keys)
		}
		return []authoritykv.Value{{Key: hot, Revision: 10, Data: []byte("hot")}, {Key: dirty, Revision: 11, Data: []byte("fresh")}}, nil
	}, 11, old, next, &stats, dirty)
	rows, err := read(ctx, []string{hot, dirty})
	if err != nil || len(rows) != 2 || next.rows[dirty].Revision != 11 || string(next.rows[dirty].Data) != "fresh" {
		t.Fatalf("physical base read did not replace old hint: %v", err)
	}
}

func BenchmarkStampedColdDirtySample125k(b *testing.B) {
	const count, active = 125_000, 1_250
	ids := make([]foundation.EntityID, count)
	for i := range ids {
		ids[i] = foundation.EntityID(i*2 + 1)
	}
	markers, old, top := stampedColdTestCache(b, ids, active)
	nextCache := func() *workCache {
		return &workCache{node: old.node, revision: 3, rowLimit: old.rowLimit, clusterID: old.clusterID,
			incarnation: old.incarnation, shards: &coldWorkShards{}}
	}
	index := &WorkIndex{revisioned: true}
	var initialStats WorkTickSampleStats
	warm := WorkSnapshot{Indexed: ids, Records: make([]Record, count)}
	misses, _ := index.reuseCachedWorkRows(&warm, old, nextCache(), workMarkerRevisions{roster: markers.rows}, true, top, &initialStats)
	layout := buildStampedColdLayout(&warm, old.shards, misses)
	if layout == nil {
		b.Fatal("missing baseline layout")
	}
	// Each arm sees the same changed markers and receives the same exact
	// typed canonical records. Backend acquisition and JSON are outside
	// this sample-planning benchmark.
	for _, formerCold := range []int{1, 4} {
		ack, advanced := markers, *old
		ack.rows = slices.Clone(markers.rows)
		for i := range 28 {
			ack.rows[i*3].revision = 2
		}
		var dirty []stampedColdChange
		for i := range formerCold {
			slot := active + i*179
			ack.rows[slot].revision = 2
			dirty = append(dirty, stampedColdChange{index: slot, id: ids[slot], revision: 2})
		}
		ack.coldAck = &stampedColdAck{previous: &markers.rows[0], layout: layout.token, stamp: 2, dirty: dirty}
		advanced.revision, advanced.coldAck = 2, ack.coldAck
		for _, enabled := range []bool{false, true} {
			b.Run(fmt.Sprintf("cold_%d/cow_%t", formerCold, enabled), func(b *testing.B) {
				var scratch WorkTickScratch
				scratch.stampedCold = &stampedColdPlan{layout: layout, markers: markers.rows, shards: old.shards, cell: top.scalarColdCell}
				scratch.sampleRecords(count, count)
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					work, next, stats := WorkSnapshot{Indexed: ids}, nextCache(), WorkTickSampleStats{}
					var exact []int
					var child *StampedColdLayout
					if enabled {
						var changed []stampedColdChange
						child, exact, changed = scratch.reuseStampedCold(&work, ack, &advanced, next, top.scalarColdCell, count, &stats)
						exact = mergeStampedColdMisses(exact, changed)
					} else {
						work.Records = scratch.sampleRecords(count, count)
						exact, _ = index.reuseCachedWorkRows(&work, &advanced, next, workMarkerRevisions{roster: ack.rows}, true, top, &stats)
						// The ordinary path establishes a layout only
						// if the prior cache does not contain dirty slots.
						child = buildStampedColdLayout(&work, advanced.shards, exact)
					}
					if len(exact) != active+formerCold || next.shards.count != count-len(exact) ||
						next.bytes != (count-len(exact))*300 || (child != nil) != enabled ||
						stats.stampedColdDirtyReused != enabled || work.Records[count-1].Revision != 1 {
						b.Fatal("sample differs from expected coverage or did not exercise COW")
					}
					for _, i := range exact {
						row := &work.Records[i]
						row.Authority.Entity = ids[i]
						row.State.Velocity.X = 1
						row.Revision = ack.rows[i].revision
					}
					scratch.Reset()
				}
			})
		}
	}
}
