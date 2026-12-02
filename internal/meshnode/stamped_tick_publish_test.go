package meshnode

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/meshreplica"
)

func readStampedPublishInventory(t testing.TB, n *Node) authority.WorkSnapshot {
	t.Helper()
	n.tickScratch.EnableStampedColdReuse()
	var sample tickInventory
	for range 3 {
		var err error
		sample, err = n.readTickInventory(context.Background(), tickCombined, true, &n.tickScratch)
		if err != nil {
			t.Fatal(err)
		}
	}
	if sample.work.StampedColdLayout() == nil {
		t.Fatalf("fixture did not establish reusable stamped cold slots: %+v", sample.stats)
	}
	return sample.work
}

func TestStampedTickCostsRetainRealOrderTimersAndMixedOwners(t *testing.T) {
	ctx := context.Background()
	n := stampedColdNode(t)
	for i := range 1057 {
		spec := entity.Spec{Kind: "unit", Position: foundation.Vec2{X: float64(i) / 500}}
		if i%19 == 0 || i == 63 || i == 64 {
			spec.Velocity.X = 1
		}
		if _, err := n.store.Create(ctx, n.identity(), spec); err != nil {
			t.Fatal(err)
		}
	}
	work := readStampedPublishInventory(t, n)
	// Only exact slots can be replaced by motion acknowledgements or slow jobs.
	classified := 0
	for start, end := work.NextPreMotionSpan(0); start < end; start, end = work.NextPreMotionSpan(end) {
		for i := start; i < end; i++ {
			row := &work.Records[i]
			switch classified % 5 {
			case 0:
				row.Authority.Node = "remote"
			case 1:
				row.Deleted = true
			case 2:
				row.Timers = []authority.Timer{{ID: "one"}, {ID: "two"}}
			case 3:
				row.Authority.Incarnation = "replaced"
			case 4:
				row.Migration = &authority.Migration{Stage: authority.Preparing}
			}
			classified++
		}
	}
	if classified < 5 {
		t.Fatal("fixture did not exercise mixed exact records")
	}
	var cold []tickVelocityCommit
	// Cross the 64-bit boundaries and the end of the original complement.
	for _, slot := range []int{len(work.Records) - 1, 62, 1, 65} {
		row := &work.Records[slot]
		if row.State.Velocity != (foundation.Vec2{}) || !n.owns(*row) || row.Deleted {
			t.Fatalf("fixture dirty slot %d was not stationary", slot)
		}
		row.State.Velocity.X = 2
		request := &tickVelocityRequest{input: queuedTickVelocityInput(row.Authority.Entity, "histogram-dirty")}
		cold = append(cold, tickVelocityCommit{recordIndex: slot, request: request, owner: row.Authority})
	}
	rows := tickRowsAfterMotion(work, cold, nil)
	if !rows.classified || !slices.Equal(rows.dirty, []int{1, 62, 65, len(work.Records) - 1}) {
		t.Fatal("classification did not retain the confirmed sorted complement")
	}
	n.collectCosts(work.Records, 77)
	full := *n.load.entities.Load()
	n.collectWorkCosts(work, 77, rows)
	got := *n.load.entities.Load()
	if got.sampledAt.Before(full.sampledAt) {
		t.Fatal("the load report did not preserve a fresh monotonic sampling time")
	}
	got.sampledAt = full.sampledAt
	if !reflect.DeepEqual(full, got) || got.topologyRevision != 77 || got.Pending == 0 || got.Active == 0 || got.MailboxDepth == 0 {
		t.Fatalf("cold span aggregation diverged from dense costs: dense=%+v optimized=%+v", full, got)
	}
	var want []foundation.Vec2
	real := 0
	stride := (len(work.Records) + 127) / 128
	for _, record := range work.Records {
		if n.owns(record) && !record.Deleted {
			if real%stride == 0 {
				want = append(want, record.State.Position)
			}
			real++
		}
	}
	if real != got.Real || len(want) != len(got.Histogram) {
		t.Fatal("mixed owners changed histogram sampling ordinals")
	}
	for i, position := range want {
		if got.Histogram[i].Position != position {
			t.Fatalf("histogram sample %d used the wrong record", i)
		}
	}
}

func TestStampedDurableTickPublishesAcknowledgedColdStart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	n := stampedColdNode(t)
	n.config.DurableStickyOwnership = true
	n.config.SimulationMode = simulation.Hybrid
	n.config.TickInterval = 50 * time.Millisecond
	n.config.StickyMotionPageGuards = true
	n.config.StickyMotionTickVelocity = true
	n.config.StickyMotionColdVelocityBatch = true
	n.tickVelocity = newTickVelocityQueue(tickVelocityLimit)
	defer n.tickVelocity.close()
	coldID := coldTickRecord(t, n, 0).Authority.Entity
	for range 1024 {
		if _, err := n.store.Create(ctx, n.identity(), entity.Spec{Kind: "stationary"}); err != nil {
			t.Fatal(err)
		}
	}
	snapshot := readStampedPublishInventory(t, n)
	if start, end := snapshot.NextPreMotionSpan(0); start != end {
		t.Fatal("expected a stationary published layout")
	}
	if err := n.installWork(snapshot); err != nil {
		t.Fatal(err)
	}
	// End a clean stationary Tick first so the next Tick can borrow its
	// scalar rows. Any cold activation then changes the borrowed array.
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := n.store.RaiseEntityIDFloor(ctx, 10_000); err != nil {
		t.Fatal(err)
	}
	input := queuedTickVelocityInput(coldID, "cold-stamped")
	request := queueTickVelocity(t, n.tickVelocity, ctx, input)
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	reply := n.tickVelocity.wait(request, time.Time{})
	active := readTickMover(t, n, coldID)
	if reply.err != nil || reply.fallback || active.State.Velocity != input.Command.Vector || n.known[coldID].revision != active.Revision {
		t.Fatalf("the fast projection hid an acknowledged cold write: %+v, %+v", reply, active)
	}
	if costs := n.load.entities.Load(); costs.Real != 1025 || costs.Active != 1 || costs.Pending != 0 {
		t.Fatalf("the changed cold row did not contribute to load: %+v", costs)
	}
	if retained := n.load.workTickSample.stampedColdScratchRowsReused.Load(); retained != 1025 {
		t.Fatalf("expected the activation Tick to begin with retained cold rows, got %d", retained)
	}
	if !reflect.DeepEqual(snapshot.Records[0], authority.Record{}) ||
		!reflect.DeepEqual(snapshot.Records[len(snapshot.Records)-1], authority.Record{}) {
		t.Fatal("the activation Tick did not release the entire borrowed array")
	}
	after, err := n.readTickInventory(ctx, tickCombined, true, &n.tickScratch)
	if err != nil || after.stats.StampedColdScratchRowsReused != 0 ||
		after.records[0].State.Velocity != input.Command.Vector {
		t.Fatalf("the activation Tick retained its changed cold row: %+v %v", after.stats, err)
	}
}

func TestStampedDurableTickReleasesScratchOnPrelockAndPublicationFailure(t *testing.T) {
	for _, tc := range []struct {
		name    string
		prelock bool
		want    error
	}{
		{name: "locked resample", prelock: true},
		{name: "invalid replica feed", want: meshreplica.ErrInvalidFeed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			n := stampedColdNode(t)
			n.config.DurableStickyOwnership = true
			n.config.SimulationMode = simulation.Hybrid
			n.config.TickInterval = 50 * time.Millisecond
			n.config.StickyMotionPrelockRead = tc.prelock
			for range 1025 {
				if _, err := n.store.Create(ctx, n.identity(), entity.Spec{Kind: "stationary"}); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := n.currentTopology(ctx); err != nil {
				t.Fatal(err)
			}
			snapshot := readStampedPublishInventory(t, n)
			if tc.want != nil {
				n.feed = meshreplica.NewFeed("", 1)
			}
			if err := n.tick(ctx); !errors.Is(err, tc.want) {
				t.Fatalf("tick returned %v, want %v", err, tc.want)
			}
			if tc.prelock && n.load.motionPrelock[prelockFallback].nanos.Load() == 0 {
				t.Fatal("fixture did not exercise a discarded prelock sample")
			}
			if !reflect.DeepEqual(snapshot.Records[0], authority.Record{}) ||
				!reflect.DeepEqual(snapshot.Records[len(snapshot.Records)-1], authority.Record{}) ||
				n.load.workTickSample.stampedColdScratchRowsReused.Load() != 0 {
				t.Fatal("a discarded read or rejected publication retained the borrow")
			}
		})
	}
}

func TestStampedTickProjectionRollsBackInvalidExactRow(t *testing.T) {
	ctx := context.Background()
	n := stampedColdNode(t)
	n.config.StickyMotionStampedScopeReuse = true
	for i := range 1025 {
		spec := entity.Spec{Kind: "unit"}
		if i == 64 {
			spec.Velocity.X = 1
		}
		if _, err := n.store.Create(ctx, n.identity(), spec); err != nil {
			t.Fatal(err)
		}
	}
	first := readStampedPublishInventory(t, n)
	if err := n.installWork(first); err != nil {
		t.Fatal(err)
	}
	previous, scope := n.projection.Load(), n.scopeRevision
	if _, err := n.store.RaiseEntityIDFloor(ctx, 4096); err != nil {
		t.Fatal(err)
	}
	second, err := n.readTickInventory(ctx, tickCombined, true, &n.tickScratch)
	if err != nil || second.work.StampedColdLayout() == nil || second.work.StampedColdPublication() != n.projectedCold || second.work.Revision <= scope {
		t.Fatalf("fixture did not prove the same advancing layout: %v", err)
	}
	start, end := second.work.NextPreMotionSpan(0)
	if start != 64 || end != 65 {
		t.Fatalf("unexpected exact span [%d, %d)", start, end)
	}
	row := &second.work.Records[start]
	id, known := row.Authority.Entity, n.known[row.Authority.Entity]
	row.Authority.Epoch = 0
	row.Revision = second.work.Revision
	if err := n.installAt(second.work, tickRowsAfterMotion(second.work, nil, nil)); !errors.Is(err, meshreplica.ErrInvalidFeed) {
		t.Fatalf("invalid exact row returned %v", err)
	}
	if n.known[id] != known || n.projection.Load() != previous || n.scopeRevision != scope || n.projectedCold != (authority.StampedColdPublication{}) || n.projectionExceptions != nil {
		t.Fatal("failed publication mutated visible state, scope or retained a reuse certificate")
	}
	retry, err := n.readTickInventory(ctx, tickCombined, true, &n.tickScratch)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.installAt(retry.work, tickRowsAfterMotion(retry.work, nil, nil)); err != nil || n.scopeRevision != retry.work.Revision || !n.hasLocalReplica(id) {
		t.Fatalf("full reconciliation did not recover the valid snapshot: %v", err)
	}
}

func BenchmarkStampedTickPublish11875(b *testing.B) {
	benchmarkStampedTickPublish(b, 11_875, 1_250)
}

func BenchmarkStampedTickPublish125k(b *testing.B) {
	benchmarkStampedTickPublish(b, 125_000, 1_250)
}

func benchmarkStampedTickPublish(b *testing.B, population, moving int) {
	b.Helper()
	ctx := context.Background()
	fixture := stampedColdNode(b)
	fixture.config.StickyMotionStampedScopeReuse = true
	for i := range population {
		spec := entity.Spec{Kind: "unit", Position: foundation.Vec2{X: float64(i%257) / 256},
			Components: map[string]entity.Component{"appearance": {Public: true, Data: make([]byte, 32)}}}
		if (i+1)*moving/population > i*moving/population {
			spec.Velocity.X = 1
		}
		if _, err := fixture.store.Create(ctx, fixture.identity(), spec); err != nil {
			b.Fatal(err)
		}
	}
	work := readStampedPublishInventory(b, fixture)
	var movers []int
	for start, end := work.NextPreMotionSpan(0); start < end; start, end = work.NextPreMotionSpan(end) {
		for i := start; i < end; i++ {
			movers = append(movers, i)
		}
	}
	if len(movers) != moving {
		b.Fatalf("expected %d exact movers in the proved cold layout, got %d", moving, len(movers))
	}
	type variant struct {
		name      string
		optimized bool
		dirty     bool
	}
	variants := []variant{{"per_row", false, false}, {"cold_spans", true, false}}
	if population == 125_000 {
		variants = append(variants, variant{"dirty_per_row", false, true}, variant{"dirty_spans", true, true})
	}
	for _, variant := range variants {
		if population == 125_000 && !variant.dirty {
			b.Run("costs_"+variant.name, func(b *testing.B) {
				n := &Node{member: fixture.member}
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					n.collectWorkCosts(work, 1, tickPublicationRows{classified: variant.optimized})
				}
				b.StopTimer()
				if costs := n.load.entities.Load(); costs.Real != population || costs.Active != moving || len(costs.Histogram) != 128 {
					b.Fatal("load costs differed from the fixed inventory")
				}
			})
		}
		b.Run(variant.name, func(b *testing.B) {
			n := &Node{config: fixture.config, member: fixture.member,
				known: make(map[foundation.EntityID]knownProjection), feed: meshreplica.NewFeed(fixture.member.Incarnation, 8)}
			view := work
			view.Records = slices.Clone(work.Records)
			if err := n.installWork(view); err != nil {
				b.Fatal(err)
			}
			var coldCommits []tickVelocityCommit
			var coldSlots []int
			if variant.dirty {
				coldSlots = []int{0, population / 4, population / 2, population - 3}
				for _, slot := range coldSlots {
					if _, exists := slices.BinarySearch(movers, slot); exists {
						b.Fatalf("slot %d is already hot", slot)
					}
					owner := view.Records[slot].Authority
					request := &tickVelocityRequest{input: queuedTickVelocityInput(owner.Entity, "dirty-start")}
					coldCommits = append(coldCommits, tickVelocityCommit{owner: owner, request: request, recordIndex: slot})
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				view.Revision++
				for _, i := range movers {
					row := &view.Records[i]
					row.Revision = view.Revision
					row.State.Position.X = float64(view.Revision % 3)
					row.State.Version++
					row.State.ViewVersion++
				}
				for _, slot := range coldSlots {
					row := &view.Records[slot]
					row.Revision = view.Revision
					row.State.Version++
					row.State.Velocity.X = 2
				}
				var rows tickPublicationRows
				if variant.optimized {
					rows = tickRowsAfterMotion(view, coldCommits, nil)
				}
				if err := n.installAt(view, rows); err != nil {
					b.Fatal(err)
				}
				n.collectWorkCosts(view, 1, rows)
			}
			b.StopTimer()
			replicas := n.localReplicas(n.config.Bounds)
			if len(replicas) != population || replicas[movers[0]].View.Position.X != float64(view.Revision%3) ||
				n.load.entities.Load().Real != population || n.load.entities.Load().Active != moving+len(coldSlots) {
				b.Fatal("publication or load differed from the fixed inventory")
			}
		})
	}
}
