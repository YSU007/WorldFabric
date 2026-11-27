package meshnode

import (
	"context"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
)

func TestWorkHorizonDiscardsStaleProjectionAndKeepsFutureWrites(t *testing.T) {
	ctx := context.Background()
	n := newTickFixture(t, authoritykv.NewMemory())
	index, err := n.store.EnsureWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	n.workIndex = index

	active, err := n.store.Create(ctx, n.identity(), entity.Spec{Kind: "unit"})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	views := n.localReplicas(n.config.Bounds)
	if len(views) != 1 || views[0].View.ID != active.Authority.Entity {
		t.Fatalf("initial scope missing: %+v", views)
	}
	previous, err := index.List(ctx, n.member.Node, false)
	if err != nil || len(previous.Indexed) != 1 {
		t.Fatal(previous, err)
	}
	if _, err := n.store.Commit(ctx, n.identity(), active, authority.Update{State: active.State, Deleted: true}); err != nil {
		t.Fatal(err)
	}
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if n.scopeRevision <= previous.Revision || len(n.known) != 0 || len(n.localReplicas(n.config.Bounds)) != 0 {
		t.Fatalf("missing scope withdrawal %d->%d: %+v", previous.Revision, n.scopeRevision, n.known)
	}
	if err := n.install(active); err != nil {
		t.Fatal(err)
	}
	if len(n.localReplicas(n.config.Bounds)) != 0 {
		t.Fatal("old activation resurrected retired projection")
	}

	empty, err := index.List(ctx, n.member.Node, false)
	if err != nil || len(empty.Indexed) != 0 {
		t.Fatal(empty, err)
	}
	future, err := n.store.Create(ctx, n.identity(), entity.Spec{Kind: "new actor", Velocity: foundation.Vec2{X: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.install(future); err != nil {
		t.Fatal(err)
	}
	if err := n.installWork(empty); err != nil {
		t.Fatal(err)
	}
	views = n.localReplicas(n.config.Bounds)
	if len(views) != 1 || views[0].View.ID != future.Authority.Entity {
		t.Fatalf("old scope removed later activation: %+v", views)
	}
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	after, err := n.store.Get(ctx, future.Authority.Entity)
	if err != nil || after.State.Position.X != .001 || after.State.Version != 2 {
		t.Fatal(after, err)
	}
	views = n.localReplicas(n.config.Bounds)
	if len(views) != 1 || views[0].View.Position != after.State.Position {
		t.Fatalf("scoped tick projection missing: %+v", views)
	}
}
