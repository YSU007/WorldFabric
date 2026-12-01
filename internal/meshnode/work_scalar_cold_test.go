package meshnode

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
)

func TestWorkerScalarColdInventoryPreservesProjectionAndCosts(t *testing.T) {
	ctx := context.Background()
	n := scalarColdFixture(t)
	spec := entity.Spec{Kind: "unit", Components: map[string]entity.Component{
		"public": {Public: true, Data: []byte("original")}, "private": {Data: []byte("secret")},
	}}
	cold, err := n.store.Create(ctx, n.identity(), spec)
	if err != nil {
		t.Fatal(err)
	}
	spec.Velocity.X = 1
	mover, err := n.store.Create(ctx, n.identity(), spec)
	if err != nil {
		t.Fatal(err)
	}
	sample := func() tickInventory {
		t.Helper()
		inventory, err := n.readTickInventory(ctx, tickCombined, true, nil)
		if err != nil || inventory.topology == nil {
			t.Fatalf("guarded inventory proof or sample missing: %v", err)
		}
		return inventory
	}
	baseline, warm := sample(), sample()
	if len(warm.records) != 2 || len(warm.work.Indexed) != 2 || warm.records[0].Authority != cold.Authority ||
		warm.records[0].State.Components != nil || warm.records[1].Authority != mover.Authority ||
		string(warm.records[1].State.Components["public"].Data) != "original" {
		t.Fatalf("stationary or moving candidate changed: %+v", warm.records)
	}
	topologyRevision := n.topology.Load().revision
	n.collectCosts(baseline.records, topologyRevision)
	beforeCosts := *n.load.entities.Load()
	n.collectCosts(warm.records, topologyRevision)
	afterCosts := *n.load.entities.Load()
	afterCosts.sampledAt = beforeCosts.sampledAt
	if !reflect.DeepEqual(beforeCosts, afterCosts) || afterCosts.Real != 2 || afterCosts.Active != 1 {
		t.Fatalf("balancer costs changed: before=%+v after=%+v", beforeCosts, afterCosts)
	}
	view, err := warm.work.PublicViewAt(0)
	if err != nil || string(view.Components["public"]) != "original" || len(view.Components) != 1 {
		t.Fatalf("deferred projection changed or exposed private data: %+v %v", view, err)
	}
	view.Components["public"][0] = 'x'
	delete(view.Components, "public")
	full, _, _, err := n.workIndex.ListForCompactMotionGuardReuse(ctx, n.identity())
	if err != nil || len(full.Records) != 2 || string(full.Records[0].State.Components["private"].Data) != "secret" {
		t.Fatalf("ordinary guarded inventory lost mutation-owned state: %+v %v", full, err)
	}
	full.Records[0].State.Components["public"].Data[0] = 'x'
	plain, err := n.workIndex.List(ctx, n.member.Node, false)
	if err != nil || len(plain.Records) != 2 || string(plain.Records[0].State.Components["public"].Data) != "original" {
		t.Fatalf("ordinary WorkIndex inventory aliased cache state: %+v %v", plain, err)
	}
	if err := n.installWork(warm.work); err != nil {
		t.Fatal(err)
	}
	if initial := n.localReplicas(n.config.Bounds); len(initial) != 2 || string(initial[0].View.Components["public"]) != "original" {
		t.Fatalf("first projection lost deferred component bytes: %+v", initial)
	}
	state, err := entity.Restore(cold.State)
	if err != nil {
		t.Fatal(err)
	}
	if err := state.Apply(entity.Command{Target: cold.Authority.Entity, Kind: entity.SetComponent, Key: "public",
		Component: entity.Component{Public: true, Data: []byte("updated")}}); err != nil {
		t.Fatal(err)
	}
	updated, err := n.store.Commit(ctx, n.identity(), cold, authority.Update{State: state.Snapshot()})
	if err != nil {
		t.Fatal(err)
	}
	change := sample()
	if change.records[0].Revision != updated.Revision || string(change.records[0].State.Components["public"].Data) != "updated" {
		t.Fatalf("changed marker did not read the materialized canonical row: %+v", change.records[0])
	}
	n.config.DurableSparseProjection = true
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	projected := n.localReplicas(n.config.Bounds)
	if len(projected) != 2 || string(projected[0].View.Components["public"]) != "updated" || projected[1].View.Position.X <= 0 {
		t.Fatalf("cold projection or normal motion update missing: %+v", projected)
	}

	if _, err := n.store.Commit(ctx, n.identity(), updated, authority.Update{State: updated.State, Deleted: true}); err != nil {
		t.Fatal(err)
	}
	withdrawal := sample()
	future, err := n.store.Create(ctx, n.identity(), entity.Spec{Kind: "later"})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.install(future); err != nil {
		t.Fatal(err)
	}
	if err := n.installWork(withdrawal.work); err != nil {
		t.Fatal(err)
	}
	if n.scopeRevision != withdrawal.revision || n.hasLocalReplica(cold.Authority.Entity) || !n.hasLocalReplica(future.Authority.Entity) {
		t.Fatalf("sample horizon lost membership or removed a future row: horizon=%d", n.scopeRevision)
	}
}

func TestWorkerScalarColdInventoryRetainsOldIncarnationForRecovery(t *testing.T) {
	ctx := context.Background()
	n := scalarColdFixture(t)
	old := n.identity()
	before, err := n.store.Create(ctx, old, entity.Spec{Kind: "owner", Components: map[string]entity.Component{
		"public": {Public: true, Data: []byte("survives")},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n.readTickInventory(ctx, tickCombined, true, nil); err != nil {
		t.Fatal(err)
	}
	if err := n.store.Detach(ctx, old); err != nil {
		t.Fatal(err)
	}
	n.member.Incarnation = "replacement"
	if err := n.store.Attach(ctx, n.member); err != nil {
		t.Fatal(err)
	}
	sampled, err := n.readTickInventory(ctx, tickCombined, true, nil)
	if err != nil || len(sampled.records) != 1 || sampled.records[0].Authority != before.Authority ||
		string(sampled.records[0].State.Components["public"].Data) != "survives" {
		t.Fatalf("replacement received an incomplete recovery candidate: %+v %v", sampled.records, err)
	}
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	after, err := n.store.Get(ctx, before.Authority.Entity)
	if err != nil || after.Authority.Incarnation != n.member.Incarnation || after.Authority.Epoch <= before.Authority.Epoch {
		t.Fatalf("recovery did not fence the previous incarnation: %+v %v", after, err)
	}
	if _, err := n.store.Commit(ctx, old, before, authority.Update{State: before.State}); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("previous incarnation could write: %v", err)
	}
	if got := n.localReplicas(n.config.Bounds); len(got) != 1 || string(got[0].View.Components["public"]) != "survives" {
		t.Fatalf("recovered row was not projected from canonical components: %+v", got)
	}
}

func TestWorkerTickScratchSurvivesHybridPassAndPrelockResample(t *testing.T) {
	ctx := context.Background()
	n := scalarColdFixture(t)
	n.config.SimulationMode = simulation.Hybrid
	n.config.StickyMotionPrelockRead = true
	n.config.DurableSparseProjection = true
	stationary, err := n.store.Create(ctx, n.identity(), entity.Spec{Kind: "city", Components: map[string]entity.Component{
		"public": {Public: true, Data: []byte("projected")},
	}})
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 3)
	for _, pass := range []tickPass{tickMotion, tickEvents, tickCombined} {
		go func() { result <- n.runTick(ctx, pass) }()
	}
	for range 3 {
		if err := <-result; err != nil {
			t.Fatal(err)
		}
	}
	projected := n.localReplicas(n.config.Bounds)
	if len(projected) != 1 || projected[0].View.ID != stationary.Authority.Entity ||
		string(projected[0].View.Components["public"]) != "projected" {
		t.Fatalf("publication did not survive scratch reset: %+v", projected)
	}
	costs := n.load.entities.Load()
	if costs == nil || costs.Real != 1 || costs.Active != 0 {
		t.Fatalf("re-sampled inventory did not publish costs: %+v", costs)
	}
	requirePrelockCounts(t, n, 2, 0, 2, 2)
}

func scalarColdFixture(t *testing.T) *Node {
	t.Helper()
	n := newTickFixtureWithPageWire(t, prelockMemory{authoritykv.NewMemory()}, true, true, true, true)
	n.config.StickyMotionGuardReuse = true
	n.config.StickyMotionScalarColdInventory = true
	return n
}
