package authority

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestStampedColdAckReusesOnlyPairedMissRefresh(t *testing.T) {
	for _, tc := range []struct {
		name string
		want bool
	}{
		{name: "confirmed stop", want: true},
		{name: "cold slot refreshed"},
		{name: "unknown acknowledgement"},
		{name: "foreign roster revision"},
		{name: "changed topology proof"},
		{name: "changed member proof"},
		{name: "marker publication only"},
		{name: "cache publication only"},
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
			if layout == nil || layout.entries[0] != nil || layout.entries[1] == nil || len(layout.misses) != 1 {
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
			if tc.name == "cold slot refreshed" {
				updated, applied, err = proof.TryCommitColdVelocities(ctx, actor, member.Cell, writer.TopologyRevision(),
					[]MotionVelocityInput{input})
			} else {
				if tc.name == "unknown acknowledgement" {
					backend.afterCommit = authoritykv.ErrResultUnknown
				}
				updated, applied, err = writer.TryCommitPageGuarded(ctx, work.Records[:1], time.Now(), time.Second, nil)
			}
			if tc.name == "unknown acknowledgement" {
				if applied || !errors.Is(err, authoritykv.ErrResultUnknown) {
					t.Fatalf("unexpected unknown outcome: %t %v", applied, err)
				}
			} else if err != nil || !applied || len(updated) != 1 {
				t.Fatalf("guarded refresh did not commit: %t %v", applied, err)
			}
			proof.PublishRosterAcknowledgements(writer)
			marker, cache := index.stickyMarkers.Load(), index.cached.Load()
			if tc.name == "cold slot refreshed" || tc.name == "unknown acknowledgement" {
				if marker.coldAck != nil || cache.coldAck != nil {
					t.Fatal("changed cold row or unknown result acquired a layout witness")
				}
			} else if marker.coldAck == nil || marker.coldAck != cache.coldAck {
				t.Fatal("confirmed moving miss did not publish a shared witness")
			}

			var foreign foundation.EntityID
			switch tc.name {
			case "foreign roster revision":
				foreign = createRosterCacheRow(t, store, actor, "foreign to the cursor").Authority.Entity
			case "changed topology proof", "changed member proof":
				key := store.topologyKey()
				if tc.name == "changed member proof" {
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
			got, _, stats := read()
			if stats.stampedColdAckReused != tc.want ||
				(index.RosterAckMetrics()["cold_layout_reuse"] != 0) != tc.want {
				t.Fatalf("reuse=%t counter=%d want=%t", stats.stampedColdAckReused, index.RosterAckMetrics()["cold_layout_reuse"], tc.want)
			}
			if foreign != 0 && !slices.Contains(got.Indexed, foreign) {
				t.Fatal("foreign admission was hidden by a stale roster")
			}
			if tc.want && (stats.StampedColdRowsReused != 1025 || got.StampedColdLayout() != nil || scratch.stampedCold != nil) {
				t.Fatal("the newly admitted stopped row failed to revoke the reused layout after this sample")
			}
			if tc.name == "cold slot refreshed" {
				if got.Records[1].Authority.Entity != cold.Authority.Entity || got.Records[1].State.Velocity != input.Command.Vector {
					t.Fatal("changed cold row did not reach the canonical read path")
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
		coldLayout: &StampedColdLayout{entries: make([]*cachedWorkRow, maxEventMarkerChanges+1)},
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
		changes: make(map[int]int64, changes), coldLayout: &StampedColdLayout{entries: make([]*cachedWorkRow, 125_000)},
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
