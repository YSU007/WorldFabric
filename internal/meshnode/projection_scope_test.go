package meshnode

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/meshreplica"
)

func TestStampedProjectionScopeMatchesFullRetirement(t *testing.T) {
	ctx := context.Background()
	candidate := stampedColdNode(t)
	candidate.config.StickyMotionStampedScopeReuse = true
	control := &Node{
		config: candidate.config, member: candidate.member,
		known: make(map[foundation.EntityID]knownProjection),
		feed:  meshreplica.NewFeed(candidate.member.Incarnation, 16),
	}
	control.config.StickyMotionStampedScopeReuse = false
	spec := entity.Spec{Kind: "unit"}
	for range 1025 {
		if _, err := candidate.store.Create(ctx, candidate.identity(), spec); err != nil {
			t.Fatal(err)
		}
	}
	candidate.tickScratch.EnableStampedColdReuse()
	read := func() authority.WorkSnapshot {
		t.Helper()
		sample, err := candidate.readTickInventory(ctx, tickCombined, true, &candidate.tickScratch)
		if err != nil {
			t.Fatal(err)
		}
		return sample.work
	}
	idFloor := foundation.EntityID(4096)
	advance := func() authority.WorkSnapshot {
		t.Helper()
		idFloor++
		if _, err := candidate.store.RaiseEntityIDFloor(ctx, idFloor); err != nil {
			t.Fatal(err)
		}
		return read()
	}
	both := []*Node{control, candidate}
	requireEqual := func() {
		t.Helper()
		if !reflect.DeepEqual(control.known, candidate.known) ||
			!reflect.DeepEqual(control.localReplicas(control.config.Bounds), candidate.localReplicas(candidate.config.Bounds)) ||
			control.scopeRevision != candidate.scopeRevision {
			t.Fatal("stamped retirement diverged from complete reconciliation")
		}
	}
	install := func(snapshot authority.WorkSnapshot) {
		t.Helper()
		if err := control.installWork(snapshot); err != nil {
			t.Fatal(err)
		}
		if err := candidate.installAt(snapshot, tickRowsAfterMotion(snapshot, nil, nil)); err != nil {
			t.Fatal(err)
		}
		requireEqual()
	}
	install(read())
	read()
	install(advance())
	if candidate.projectionExceptions == nil || candidate.projectedCold == (authority.StampedColdPublication{}) {
		t.Fatal("advancing full scan did not certify complete membership")
	}

	// A later publication can expose an ID outside an already captured
	// roster, or demote an ID before the next advancing complete sample.
	prior := advance()
	outside := projectionSeed(prior.Records[0], 8192, prior.Revision+2)
	outside.State.Position.X = 2
	departed := prior.Records[1]
	departed.Revision, departed.Authority.Node = prior.Revision+2, "remote"
	for _, worker := range both {
		if err := worker.install(outside); err != nil {
			t.Fatal(err)
		}
		if err := worker.install(departed); err != nil {
			t.Fatal(err)
		}
	}
	if _, recorded := candidate.projectionExceptions[outside.Authority.Entity]; !recorded {
		t.Fatal("out-of-band arrival was not tracked")
	}
	install(prior)
	if !candidate.hasLocalReplica(outside.Authority.Entity) {
		t.Fatal("older complete scope retired a newer uncertain arrival")
	}
	install(advance())
	install(advance())
	if candidate.hasLocalReplica(outside.Authority.Entity) {
		t.Fatal("new complete scope did not retire an omitted arrival")
	}
	if _, retained := candidate.known[departed.Authority.Entity]; retained {
		t.Fatal("complete scope recheck did not remove the retired tombstone")
	}
	for _, worker := range both {
		if err := worker.install(outside); err != nil {
			t.Fatal(err)
		}
		if worker.hasLocalReplica(outside.Authority.Entity) {
			t.Fatal("stale replay crossed the complete scope fence")
		}
	}
	requireEqual()
	if candidate.load.workTickSample.stampedScopeReconciliations.Load() != 3 ||
		candidate.load.workTickSample.stampedScopeExceptionRows.Load() < 2 {
		t.Fatal("matching complete samples did not exercise the bounded path")
	}

	// A projection error cannot leave a certificate for an unapplied scope.
	rejected := advance()
	rejected.Records[0].Authority.Epoch = 0
	rejected.Records[0].Revision = rejected.Revision + 1
	for _, worker := range both {
		if err := worker.installWork(rejected); !errors.Is(err, meshreplica.ErrInvalidFeed) {
			t.Fatalf("bad replica returned %v", err)
		}
	}
	requireEqual()
	if candidate.projectionExceptions != nil {
		t.Fatal("rejected projection retained a complete-scope certificate")
	}
	install(advance())
	before := candidate.load.workTickSample.stampedScopeReconciliations.Load()
	for id := foundation.EntityID(10_000); id <= 10_000+maxProjectionScopeExceptions; id++ {
		candidate.projectionExceptions.remember(id)
	}
	if candidate.projectionExceptions != nil {
		t.Fatal("overflow silently truncated the exception set")
	}
	install(advance())
	if candidate.load.workTickSample.stampedScopeReconciliations.Load() != before || candidate.projectionExceptions == nil {
		t.Fatal("overflow did not force full reconciliation and recalibration")
	}
	install(advance())
	if candidate.load.workTickSample.stampedScopeReconciliations.Load() != before+1 {
		t.Fatal("valid reconciliation did not recover after overflow")
	}
	install(read())
	if candidate.projectionExceptions != nil {
		t.Fatal("a nonadvancing sample did not revoke its projection proof")
	}
	install(advance())
	before = candidate.load.workTickSample.stampedScopeReconciliations.Load()
	live, err := candidate.store.GetActive(ctx, 3)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := candidate.store.Commit(ctx, candidate.identity(), live, authority.Update{State: live.State, Deleted: true}); err != nil {
		t.Fatal(err)
	}
	install(read())
	if candidate.hasLocalReplica(3) || candidate.projectionExceptions != nil ||
		candidate.load.workTickSample.stampedScopeReconciliations.Load() != before {
		t.Fatal("a changed proved roster did not take full retirement")
	}
}

func BenchmarkStampedScopeRetirement125k(b *testing.B) {
	const population, moving = 125_000, 1_250
	ids := make([]foundation.EntityID, population)
	replica := new(ghost.Replica)
	known := make(map[foundation.EntityID]knownProjection, population)
	previous := make(projectionScopeExceptions, moving)
	for i := range ids {
		id := foundation.EntityID(4*i + 1)
		ids[i] = id
		known[id] = knownProjection{revision: 1, replica: replica}
	}
	for i := range moving {
		id := ids[i*(population/moving)]
		known[id] = knownProjection{revision: 2, replica: replica}
		previous[id] = struct{}{}
	}
	for _, name := range []string{"full", "exceptions"} {
		b.Run(name, func(b *testing.B) {
			n := &Node{known: known}
			pending := make(map[foundation.EntityID]knownProjection, moving)
			for id := range previous {
				pending[id] = knownProjection{revision: 3, replica: replica}
			}
			var prior projectionScopeExceptions
			if name == "exceptions" {
				prior = previous
				n.scopeExceptionScratch = make(projectionScopeExceptions, moving)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				next, ok := n.stageScopeRetirements(pending, ids, 2, prior, prior != nil)
				if !ok || len(pending) != moving || (prior != nil && len(next) != moving) {
					b.Fatal("benchmark changed candidate rows")
				}
			}
		})
	}
}
