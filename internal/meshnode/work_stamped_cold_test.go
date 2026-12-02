package meshnode

import (
	"bytes"
	"context"
	"reflect"
	"slices"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

func TestStampedColdProjectionAppliesChangedRowsAndKeepsCompleteHorizon(t *testing.T) {
	ctx := context.Background()
	n := stampedColdNode(t)
	spec := entity.Spec{Kind: "unit", Components: map[string]entity.Component{
		"name": {Public: true, Data: []byte("cold")},
	}}
	for range 1025 {
		if _, err := n.store.Create(ctx, n.identity(), spec); err != nil {
			t.Fatal(err)
		}
	}
	sample := func() tickInventory {
		t.Helper()
		n.tickScratch.EnableStampedColdReuse()
		result, err := n.readTickInventory(ctx, tickCombined, true, &n.tickScratch)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	sample()
	sample()
	first := sample()
	if first.work.StampedColdLayout() == nil {
		t.Fatal("stamped inventory did not produce a cold projection witness")
	}
	if err := n.installWork(first.work); err != nil {
		t.Fatal(err)
	}
	if n.projectedCold != first.work.StampedColdPublication() || len(n.known) != 1025 {
		t.Fatal("the full scoped publication did not establish cold coverage")
	}
	n.collectCosts(first.records, 1)
	before := *n.load.entities.Load()

	if _, err := n.store.RaiseEntityIDFloor(ctx, 2048); err != nil {
		t.Fatal(err)
	}
	second := sample()
	if second.work.StampedColdPublication() != n.projectedCold || second.stats.StampedColdRowsReused != 1025 {
		t.Fatalf("fresh proof did not reuse the established cold layout: %+v", second.stats)
	}
	n.collectCosts(second.records, 1)
	after := *n.load.entities.Load()
	after.sampledAt = before.sampledAt
	if !reflect.DeepEqual(before, after) || after.Real != 1025 {
		t.Fatal("reusing a cold row changed its cost telemetry")
	}

	// A real fenced update after sampling may replace an already cached
	// candidate during the Tick, as with acknowledged cold velocity.
	current, err := n.store.GetActive(ctx, second.records[0].Authority.Entity)
	if err != nil {
		t.Fatal(err)
	}
	state := current.State
	if err := state.ApplyKinematics(entity.Command{Target: current.Authority.Entity, Kind: entity.Move, Vector: foundation.Vec2{X: 1}}); err != nil {
		t.Fatal(err)
	}
	updated, err := n.store.Commit(ctx, n.identity(), current, authority.Update{State: state})
	if err != nil {
		t.Fatal(err)
	}
	second.records[0] = updated
	if err := n.installWork(second.work); err != nil {
		t.Fatal(err)
	}
	if got := n.localReplicas(n.config.Bounds); len(got) != 1025 || got[0].View.Position.X != 1 ||
		string(got[1].View.Components["name"]) != "cold" {
		t.Fatal("stamped layout skipped new revision or lost a stationary replica")
	}
	deleted, err := n.store.Commit(ctx, n.identity(), updated, authority.Update{State: updated.State, Deleted: true})
	if err != nil {
		t.Fatal(err)
	}
	newScope := sample()
	if newScope.stats.StampedColdRowsReused != 0 {
		t.Fatal("changed roster reused proof from before deletion")
	}
	if err := n.installWork(newScope.work); err != nil {
		t.Fatal(err)
	}
	if n.scopeRevision < deleted.Revision || n.hasLocalReplica(updated.Authority.Entity) || n.projectedCold != (authority.StampedColdPublication{}) {
		t.Fatal("roster fallback failed to reconcile absence or invalidate the old projection proof")
	}
	var output bytes.Buffer
	n.load.workTickSample.observe(second.stats, true, true)
	n.load.workTickSample.writeStampedColdReuse(&output)
	if !bytes.Contains(output.Bytes(), []byte("dwe_world_work_tick_stamped_cold_rows_reused_total 1025\n")) {
		t.Fatalf("reuse evidence missing from Worker counters: %s", output.String())
	}
}

func stampedColdNode(t testing.TB) *Node {
	t.Helper()
	ctx := context.Background()
	member := mesh.Member{Node: "one", Cell: "west", Incarnation: "first", Endpoint: "http://localhost"}
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -4, Y: -4}, Max: foundation.Vec2{X: 4, Y: 4}}
	layout := mesh.Topology{Bounds: bounds, Assignments: []mesh.Assignment{{Node: member.Node, Cell: member.Cell, Bounds: bounds}}}
	store, err := authority.OpenStickyMotionPageGuardTopologyV2WideWithRosterStamp(ctx, prelockMemory{authoritykv.NewMemory()}, t.Name(), layout, nil)
	if err != nil {
		t.Fatal(err)
	}
	index, err := store.EnsureRevisionedWorkIndexWithCacheRows(ctx, mesh.MaxWorkCacheRows)
	if err != nil {
		t.Fatal(err)
	}
	index.EnableShardedColdRoster()
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	return &Node{
		config: mesh.Config{Bounds: bounds, StickyMotionScalarColdInventory: true, StickyMotionStampedColdReuse: true,
			DurableSparseProjection: true},
		member: member, store: store, workIndex: index, feed: meshreplica.NewFeed(member.Incarnation, 8),
		known: make(map[foundation.EntityID]knownProjection),
	}
}

func BenchmarkStampedColdProjection11875(b *testing.B) {
	const population, moving = 11875, 1250
	ctx := context.Background()
	fixture := stampedColdNode(b)
	spec := entity.Spec{Kind: "npc", Components: map[string]entity.Component{
		"appearance": {Public: true, Data: make([]byte, 32)},
	}}
	for range population {
		if _, err := fixture.store.Create(ctx, fixture.identity(), spec); err != nil {
			b.Fatal(err)
		}
	}
	fixture.tickScratch.EnableStampedColdReuse()
	var inventory tickInventory
	for range 3 {
		var err error
		inventory, err = fixture.readTickInventory(ctx, tickCombined, true, &fixture.tickScratch)
		if err != nil {
			b.Fatal(err)
		}
	}
	if len(inventory.records) != population || inventory.work.StampedColdLayout() == nil {
		b.Fatal("fixture did not establish stamped cold coverage")
	}
	for _, name := range []string{"baseline", "stamped"} {
		b.Run(name, func(b *testing.B) {
			node := &Node{
				config: fixture.config, member: fixture.member,
				known: make(map[foundation.EntityID]knownProjection), feed: meshreplica.NewFeed(fixture.member.Incarnation, 8),
			}
			node.config.StickyMotionStampedColdReuse = name == "stamped"
			snapshot := inventory.work
			snapshot.Records = slices.Clone(snapshot.Records)
			if err := node.installWork(snapshot); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				snapshot.Revision++
				for i := range moving {
					row := &snapshot.Records[i]
					row.Revision = snapshot.Revision
					row.State.Position.X = float64(snapshot.Revision % 3)
					row.State.Version++
					row.State.ViewVersion++
					row.State.Components = spec.Components
				}
				if err := node.installWork(snapshot); err != nil {
					b.Fatal(err)
				}
				node.collectCosts(snapshot.Records, 1)
			}
			b.StopTimer()
			replicas := node.localReplicas(fixture.config.Bounds)
			if len(replicas) != population || replicas[0].View.Position.X != float64(snapshot.Revision%3) ||
				replicas[moving].View.Position.X != 0 || node.load.entities.Load().Real != population {
				b.Fatal("projection changed shape, motion or cost telemetry")
			}
		})
	}
}
