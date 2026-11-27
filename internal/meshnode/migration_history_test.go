package meshnode

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestTickHandoffReconcilesACommittedMoveReplacedByItsReturn(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fixture := newControlledHandoffCohort(t, ctx, authoritykv.NewMemory(), 1, true, 1)
	source, target := fixture.nodes[0], fixture.nodes[1]
	id := fixture.ids[0]
	if err := fixture.tick(ctx, 0); err != nil {
		t.Fatal(err)
	}
	first, err := source.store.Get(ctx, id)
	if err != nil || first.Migration == nil || first.Migration.Stage != authority.Committed {
		t.Fatalf("first move did not commit: %+v %v", first, err)
	}
	state := first.State
	if err := state.ApplyKinematics(entity.Command{Kind: entity.SetVelocity, Target: id, Vector: foundation.Vec2{X: -2}}); err != nil {
		t.Fatal(err)
	}
	if _, err := target.store.Commit(ctx, target.identity(), first, authority.Update{State: state}); err != nil {
		t.Fatal(err)
	}
	if err := fixture.tick(ctx, 1); err != nil {
		t.Fatal(err)
	}
	latest, err := source.store.Get(ctx, id)
	if err != nil || !source.owns(latest) || latest.Migration == nil || latest.Migration.ID == first.Migration.ID ||
		latest.State.Position.X != -1 || latest.Authority.Epoch != first.Authority.Epoch+1 {
		t.Fatalf("return did not replace the original move: %+v %v", latest, err)
	}
	batch := tickHandoffBatch{indices: []int{0}, notice: mesh.MigrationBatchNotice{
		Source: source.identity(), Moves: []mesh.MigrationNotice{{Entity: id, MigrationID: first.Migration.ID}},
	}}
	result := []authority.Record{fixture.before[0]}
	peerRequests := fixture.peerRequests.Load()
	if err := source.reconcileHandoffBatch(ctx, result, batch, authoritykv.ErrResultUnknown); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(result[0], latest) || source.load.handoffFailures.Load() != 0 ||
		fixture.peerRequests.Load() != peerRequests {
		t.Fatalf("historical proof did not preserve canonical state: %+v", result)
	}
	batch.notice.Moves[0].MigrationID = "unknown-move"
	if err := source.reconcileHandoffBatch(ctx, result, batch, authoritykv.ErrResultUnknown); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("unobserved outcome was treated as committed: %v", err)
	}
	after, err := source.store.Get(ctx, id)
	if err != nil || !reflect.DeepEqual(after, latest) || fixture.peerRequests.Load() != peerRequests {
		t.Fatalf("reconciliation caused another movement: %+v %v", after, err)
	}
}
