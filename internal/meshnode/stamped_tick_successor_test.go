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
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/meshreplica"
)

func stampedSuccessorFixture(t testing.TB) (*Node, *velocityCohortKV) {
	t.Helper()
	backend := &velocityCohortKV{prelockStore: prelockMemory{authoritykv.NewMemory()}}
	n := newTickFixtureWithRoster(t, backend, true, true, true, true, true, true)
	n.config.StickyMotionStampedColdReuse = true
	n.config.StickyMotionStampedScopeReuse = true
	n.config.DurableSparseProjection = true
	n.workIndex.EnableShardedColdRoster()
	return n, backend
}

func TestStampedTickReusesOnlyTheProvedDirectSuccessor(t *testing.T) {
	ctx := context.Background()
	n, _ := stampedSuccessorFixture(t)
	enableVelocityCohortFixture(t, n)
	first := coldTickRecord(t, n, 0)
	second := coldTickRecord(t, n, 0)
	for range 1024 {
		if _, err := n.store.Create(ctx, n.identity(), entity.Spec{Kind: "stationary"}); err != nil {
			t.Fatal(err)
		}
	}
	parent := readStampedPublishInventory(t, n)
	if err := n.installWork(parent); err != nil {
		t.Fatal(err)
	}
	parentProof := parent.StampedColdPublication()
	if parentProof != n.projectedCold || n.projectionExceptions == nil {
		t.Fatal("fixture did not publish complete scope and cold-layout proof")
	}
	read := func() tickInventory {
		t.Helper()
		inventory, err := n.readTickInventory(ctx, tickCombined, true, &n.tickScratch)
		if err != nil {
			t.Fatal(err)
		}
		return inventory
	}
	activate := func(inventory tickInventory, id foundation.EntityID, label string) tickInventory {
		t.Helper()
		top, writer, err := inventory.topology.Topology(ctx, true)
		if err != nil || writer == nil {
			t.Fatalf("missing roster writer: %v", err)
		}
		input := queuedTickVelocityInput(id, label)
		if _, applied, err := inventory.topology.TryCommitColdVelocities(ctx, n.identity(), n.member.Cell, top.Revision,
			[]authority.MotionVelocityInput{input}); err != nil || !applied {
			t.Fatalf("failed real roster CAS for %d: %t %v", id, applied, err)
		}
		inventory.topology.PublishRosterAcknowledgements(writer)
		return read()
	}
	idFloor := foundation.EntityID(4096)
	if _, err := n.store.RaiseEntityIDFloor(ctx, idFloor); err != nil {
		t.Fatal(err)
	}
	child := activate(read(), first.Authority.Entity, "first-stamped")
	childProof := child.work.StampedColdPublication()
	if childProof == parentProof || !childProof.Follows(parentProof) || parentProof.Follows(childProof) {
		t.Fatal("the physical acknowledgment did not establish a directed child")
	}
	outside := projectionSeed(child.records[0], idFloor+1, child.work.Revision-1)
	if err := n.install(outside); err != nil || !n.hasLocalReplica(outside.Authority.Entity) {
		t.Fatalf("fixture did not publish the out-of-inventory replica: %v", err)
	}
	before := n.load.workTickSample.stampedScopeReconciliations.Load()
	if err := n.installAt(child.work, tickRowsAfterMotion(child.work, nil, nil)); err != nil {
		t.Fatal(err)
	}
	if n.load.workTickSample.stampedScopeReconciliations.Load() != before+1 || n.load.workTickSample.stampedScopeSuccessors.Load() != 1 ||
		n.hasLocalReplica(outside.Authority.Entity) ||
		n.known[first.Authority.Entity].revision != child.records[0].Revision || n.projectedCold != childProof {
		t.Fatal("proved direct child did not retire an exception or publish the formerly cold row")
	}
	winner, scope := n.projection.Load(), n.scopeRevision
	grandchild := activate(read(), second.Authority.Entity, "second-stamped")
	grandProof := grandchild.work.StampedColdPublication()
	if !grandProof.Follows(childProof) || grandProof.Follows(parentProof) {
		t.Fatal("grandchild was incorrectly certified by an older generation")
	}
	wrongRoster := grandchild.work
	wrongRoster.Indexed = slices.Clone(wrongRoster.Indexed)
	wrongRoster.Indexed[0]--
	if wrongRoster.StampedColdPublication().Follows(childProof) {
		t.Fatal("replacement keyset was eligible for bounded retirements")
	}
	goodFeed := n.feed
	n.feed = meshreplica.NewFeed("", 1)
	grandchild.records[1].Authority.Epoch = 0 // Force a replacement which the feed must refuse.
	if err := n.installAt(grandchild.work, tickRowsAfterMotion(grandchild.work, nil, nil)); !errors.Is(err, meshreplica.ErrInvalidFeed) {
		t.Fatalf("expected failed successor publication: %v", err)
	}
	if n.projection.Load() != winner || n.scopeRevision != scope || n.projectedCold != (authority.StampedColdPublication{}) || n.projectionExceptions != nil {
		t.Fatal("failed successor changed visible state or retained a certificate")
	}
	n.feed = goodFeed
	before = n.load.workTickSample.stampedScopeReconciliations.Load()
	fresh := read()
	if err := n.installAt(fresh.work, tickRowsAfterMotion(fresh.work, nil, nil)); err != nil {
		t.Fatal(err)
	}
	if n.load.workTickSample.stampedScopeReconciliations.Load() != before || n.known[second.Authority.Entity].revision != fresh.records[1].Revision {
		t.Fatal("replacement publication reused a failed successor or omitted its revision")
	}
}

func TestStampedCohortPublicationAndScratch(t *testing.T) {
	t.Run("confirmed", func(t *testing.T) { testStampedCohortPublication(t, false) })
	t.Run("second-ack-lost", func(t *testing.T) { testStampedCohortPublication(t, true) })
}

func testStampedCohortPublication(t *testing.T, lost bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	n, backend := stampedSuccessorFixture(t)
	enableVelocityCohortFixture(t, n)
	defer n.tickVelocity.close()
	var inputs []*tickVelocityRequest
	for page, count := range []int{28, 20} {
		if page > 0 {
			if _, err := n.store.RaiseEntityIDFloor(ctx, foundation.EntityID(page*authority.WideMotionPageWidth)); err != nil {
				t.Fatal(err)
			}
		}
		for range count {
			row := coldTickRecord(t, n, 0)
			inputs = append(inputs, queueTickVelocity(t, n.tickVelocity, ctx, queuedTickVelocityInput(row.Authority.Entity, "separate-cohorts")))
		}
	}
	for range 1024 {
		if _, err := n.store.Create(ctx, n.identity(), entity.Spec{Kind: "stationary"}); err != nil {
			t.Fatal(err)
		}
	}
	parent := readStampedPublishInventory(t, n)
	if err := n.installWork(parent); err != nil {
		t.Fatal(err)
	}
	if n.projectedCold == (authority.StampedColdPublication{}) || n.projectionExceptions == nil {
		t.Fatal("fixture did not establish prior proof")
	}
	if _, err := n.store.RaiseEntityIDFloor(ctx, 8192); err != nil {
		t.Fatal(err)
	}
	backend.tracking = true
	active := len(inputs)
	if lost {
		backend.loseAt = 2
		active = 28
	}
	before := n.load.workTickSample.stampedScopeReconciliations.Load()
	if err := n.tick(ctx); (err != nil) != lost || errors.Is(err, authoritykv.ErrResultUnknown) != lost || len(backend.batches) != 2 {
		t.Fatalf("unexpected result for two independently committed cohorts: %d %v", len(backend.batches), err)
	}
	if (n.projectedCold == (authority.StampedColdPublication{})) != lost || (n.projectionExceptions == nil) != lost ||
		!reflect.DeepEqual(parent.Records[0], authority.Record{}) ||
		(n.load.workTickSample.stampedScopeReconciliations.Load() == before) != lost {
		t.Fatal("projection reused an unknown outcome or a changed cold row remained in scratch")
	}
	acknowledged := uint64(0)
	if !lost {
		acknowledged = uint64(active)
	}
	if n.load.workTickSample.stampedScopeAcknowledgedRows.Load() != acknowledged {
		t.Fatal("staged ACK evidence should count only successful sparse publication")
	}
	if costs := n.load.entities.Load(); costs.Real != len(parent.Indexed) || costs.Active != active {
		t.Fatalf("load must include the known activations and exclude unknown ones: %+v", costs)
	}
	for i, input := range inputs {
		id := input.input.Command.Target
		reply := n.tickVelocity.wait(input, time.Time{})
		exact := readTickMover(t, n, id)
		if exact.State.Velocity.X != 2 || reply.fallback ||
			(i < active && (reply.err != nil || n.known[id].revision != exact.Revision)) ||
			(i >= active && (!errors.Is(reply.err, authoritykv.ErrResultUnknown) || n.known[id].revision >= exact.Revision)) {
			t.Fatalf("cohort %d changed the publish/receipt boundary: %+v", i, reply)
		}
	}
	fresh, err := n.readTickInventory(ctx, tickCombined, true, &n.tickScratch)
	if err != nil || fresh.stats.StampedColdScratchRowsReused != 0 {
		t.Fatalf("unknown cohort leaked retained scratch into the next inventory: %+v %v", fresh.stats, err)
	}
}
