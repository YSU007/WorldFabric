package authority

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestStampedColdAckRequiresPairedPublication(t *testing.T) {
	for _, tc := range []struct {
		name  string
		want  bool
		cold  bool
		mixed bool
	}{
		{name: "confirmed stop", want: true},
		{name: "cold slot refreshed", want: true, cold: true},
		{name: "mixed stop and cold start", want: true, cold: true, mixed: true},
		{name: "unknown acknowledgement"},
		{name: "foreign roster revision"},
		{name: "changed topology proof"},
		{name: "changed member proof"},
		{name: "marker publication only"},
		{name: "cache publication only"},
		{name: "cold unknown acknowledgement", cold: true},
		{name: "cold foreign roster revision", cold: true},
		{name: "cold changed topology proof", cold: true},
		{name: "cold changed member proof", cold: true},
		{name: "cold marker publication only", cold: true},
		{name: "cold cache publication only", cold: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store, index, backend, actor := rosterAckFixture(t)
			index.EnableShardedColdRoster()
			mover := stoppingRosterRow(t, store, actor)
			cold, input := createColdVelocityUnit(t, store, actor)
			for range 1024 {
				createRosterCacheRow(t, store, actor, "background")
			}
			member, err := store.Member(ctx, actor.Node)
			if err != nil {
				t.Fatal(err)
			}
			var scratch WorkTickScratch
			scratch.EnableStampedColdReuse()
			read := func() (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats) {
				t.Helper()
				work, proof, stats, err := index.ListForCompactMotionWorkerTickInto(ctx, member, true, &scratch)
				if err != nil {
					t.Fatal(err)
				}
				return work, proof, stats
			}
			read()
			read()
			work, proof, _ := read()
			layout := work.StampedColdLayout()
			if layout == nil || layout.entry(0) != nil || layout.entry(1) == nil || len(layout.misses) != 1 {
				t.Fatal("fixture lacks the original cold layout and moving miss")
			}
			_, writer, err := proof.Topology(ctx, true)
			if err != nil || writer == nil || proof.rosterAck == nil || proof.rosterAck.coldLayout != layout {
				t.Fatalf("fixture lacks a fenced roster write cursor: %v", err)
			}
			writer.EnableGuardedStops()
			oldMarker, oldCache := index.stickyMarkers.Load(), index.cached.Load()
			var updated []Record
			var applied bool
			scenario := strings.TrimPrefix(tc.name, "cold ")
			if scenario == "unknown acknowledgement" {
				backend.afterCommit = authoritykv.ErrResultUnknown
			}
			if tc.mixed {
				if rows, ok, err := writer.TryCommitPageGuarded(ctx, work.Records[:1], time.Now(), time.Second, nil); err != nil || !ok || len(rows) != 1 {
					t.Fatalf("guarded stop did not commit: %t %v", ok, err)
				}
			}
			if tc.cold {
				updated, applied, err = proof.TryCommitColdVelocities(ctx, actor, member.Cell, writer.TopologyRevision(),
					[]MotionVelocityInput{input})
			} else {
				updated, applied, err = writer.TryCommitPageGuarded(ctx, work.Records[:1], time.Now(), time.Second, nil)
			}
			if scenario == "unknown acknowledgement" {
				if applied || !errors.Is(err, authoritykv.ErrResultUnknown) {
					t.Fatalf("unexpected unknown outcome: %t %v", applied, err)
				}
			} else if err != nil || !applied || len(updated) != 1 {
				t.Fatalf("guarded refresh did not commit: %t %v", applied, err)
			}
			proof.PublishRosterAcknowledgements(writer)
			marker, cache := index.stickyMarkers.Load(), index.cached.Load()
			if scenario == "unknown acknowledgement" {
				if marker.coldAck != nil || cache.coldAck != nil {
					t.Fatal("unknown result acquired a layout witness")
				}
			} else if marker.coldAck == nil || marker.coldAck != cache.coldAck {
				t.Fatal("confirmed refresh did not publish a paired witness")
			}

			var foreign foundation.EntityID
			switch scenario {
			case "foreign roster revision":
				foreign = createRosterCacheRow(t, store, actor, "foreign to the cursor").Authority.Entity
			case "changed topology proof", "changed member proof":
				key := store.topologyKey()
				if scenario == "changed member proof" {
					key = store.memberKey(actor.Node)
				}
				control, found, err := backend.Get(ctx, key)
				if err != nil || !found {
					t.Fatalf("read control key: %v", err)
				}
				if ok, err := backend.Transact(ctx, nil, []authoritykv.Write{{Key: key, Data: control.Data}}); err != nil || !ok {
					t.Fatalf("advance control revision: %v", err)
				}
			case "marker publication only":
				index.cached.Store(oldCache)
			case "cache publication only":
				index.stickyMarkers.Store(oldMarker)
			}
			var physicalBase, physicalPage bool
			backend.observeKeys = func(keys []string) {
				physicalBase = physicalBase || slices.Contains(keys, store.motionPages.physicalRecordKey(store.recordKey(cold.Authority.Entity)))
				physicalPage = physicalPage || slices.Contains(keys, store.motionPages.pageKey(actor.Node, cold.Authority.Entity))
			}
			got, _, stats := read()
			backend.observeKeys = nil
			if stats.stampedColdAckReused != tc.want ||
				(index.RosterAckMetrics()["cold_layout_reuse"] != 0) != tc.want {
				t.Fatalf("reuse=%t counter=%d want=%t", stats.stampedColdAckReused, index.RosterAckMetrics()["cold_layout_reuse"], tc.want)
			}
			if foreign != 0 && !slices.Contains(got.Indexed, foreign) {
				t.Fatal("foreign admission was hidden by a stale roster")
			}
			if tc.want && !tc.cold && (stats.StampedColdRowsReused != 1025 || got.StampedColdLayout() != nil || scratch.stampedCold != nil) {
				t.Fatal("the newly admitted stopped row failed to revoke the reused layout after this sample")
			}
			if tc.mixed {
				if !physicalBase || !physicalPage || !stats.stampedColdDirtyReused || got.StampedColdLayout() != nil ||
					scratch.stampedCold != nil || stats.StampedColdRowsReused != 1024 ||
					got.Records[0].State.Velocity != (foundation.Vec2{}) || index.cached.Load().shards.admitted != 1 {
					t.Fatalf("new stop admission must invalidate the trimmed layout: %+v", stats)
				}
			} else if tc.cold && tc.want {
				if !physicalBase || !physicalPage || !stats.stampedColdDirtyReused || got.StampedColdLayout() == nil || got.StampedColdLayout() == layout ||
					got.StampedColdLayout().entry(1) != nil || layout.entry(1) == nil || stats.StampedColdRowsReused != 1024 ||
					stats.MarkerRosterColdCachedRows != 1024 || stats.MarkerRosterColdCachedBytes != oldCache.bytes-layout.entry(1).size ||
					oldCache.shards.count != 1025 || got.coldShards.ref(cold.Authority.Entity) != nil || oldCache.shards.ref(cold.Authority.Entity) == nil ||
					stats.CanonicalRequests == 0 || stats.MarkerRosterColdShardRowsCopied == 0 || stats.StampedColdScratchRowsReused != 0 {
					t.Fatalf("changed slot was not copied, accounted and materialized separately: %+v", stats)
				}
				if got.Records[1].Authority.Entity != cold.Authority.Entity || got.Records[1].State.Velocity != input.Command.Vector {
					t.Fatal("changed cold row did not reach the canonical read path")
				}
			}
			if tc.cold {
				if got.Records[1].Authority.Entity != cold.Authority.Entity || got.Records[1].State.Velocity != input.Command.Vector {
					t.Fatal("canonical activation did not survive refresh rejection")
				}
			} else if got.Records[0].Authority.Entity != mover.Authority.Entity ||
				got.Records[0].State.Velocity != (foundation.Vec2{}) || got.Records[0].Revision <= mover.Revision {
				t.Fatal("moving miss did not refresh from the storage proof")
			}
		})
	}
}

func TestStampedColdAckBoundsWitness(t *testing.T) {
	cursor := &rosterWriteCursor{
		changes:    make(map[int]int64, maxEventMarkerChanges+1),
		coldLayout: newStampedColdLayout(maxEventMarkerChanges + 1),
	}
	for i := range maxEventMarkerChanges + 1 {
		cursor.changes[i] = 1
	}
	if (&WorkTickTopology{}).stampedColdAcknowledgement(cursor) != nil {
		t.Fatal("an oversized refresh acquired a layout witness")
	}
}

func BenchmarkStampedColdAckWitness(b *testing.B) {
	const changes = 28
	actor := mesh.Identity{Node: "world", Incarnation: "one"}
	store := &Store{}
	cursor := &rosterWriteCursor{
		base: &eventWorkMarkers{rows: make([]eventWorkMarker, 125_000)}, stamp: 3,
		changes: make(map[int]int64, changes), coldLayout: newStampedColdLayout(125_000),
	}
	for i := range changes {
		cursor.changes[i] = 3
	}
	proof := WorkTickTopology{actor: actor, store: store, reads: exactRead{values: map[string]authoritykv.Value{
		store.memberKey(actor.Node): {Revision: 1},
		store.topologyKey():         {Revision: 2},
	}}}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if proof.stampedColdAcknowledgement(cursor) == nil {
			b.Fatal("bounded refresh lost its witness")
		}
	}
}
