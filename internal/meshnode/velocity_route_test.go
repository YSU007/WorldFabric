package meshnode

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type velocityRouteKV struct {
	*authoritykv.Memory
	routeReads atomic.Int32
	ownerReads atomic.Int32
	writes     atomic.Int32
	loseAck    atomic.Bool
}

func (kv *velocityRouteKV) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	for _, key := range keys {
		if strings.Contains(key, "/receipts/") {
			switch len(keys) {
			case 3:
				kv.routeReads.Add(1)
			case 4:
				kv.ownerReads.Add(1)
			}
			break
		}
	}
	return kv.Memory.GetMany(ctx, keys)
}

func (kv *velocityRouteKV) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	ok, rev, err := kv.Memory.TransactRevision(ctx, checks, writes)
	for _, write := range writes {
		if strings.Contains(write.Key, "/receipts/") {
			kv.writes.Add(1)
			if ok && err == nil && kv.loseAck.CompareAndSwap(true, false) {
				return false, 0, errors.Join(authoritykv.ErrResultUnknown, authority.ErrStaleRoute)
			}
			break
		}
	}
	return ok, rev, err
}

func (kv *velocityRouteKV) assertCalls(t *testing.T, route, owner, writes int32) {
	t.Helper()
	gotRoute, gotOwner, gotWrites := kv.routeReads.Swap(0), kv.ownerReads.Swap(0), kv.writes.Swap(0)
	if gotRoute != route || gotOwner != owner || gotWrites != writes {
		t.Fatalf("route reads=%d, owner reads=%d, receipt CAS=%d, want %d/%d/%d",
			gotRoute, gotOwner, gotWrites, route, owner, writes)
	}
}

func velocityRouteRequest(id string, record authority.Record, speed float64) mesh.CommandRequest {
	return mesh.CommandRequest{ID: id, Command: entity.Command{
		Target: record.Authority.Entity, Kind: entity.SetVelocity,
		Vector: foundation.Vec2{X: speed}, ExpectedVersion: record.State.Version,
	}}
}

func TestDurableVelocityHintUsesOneReadAndPrioritizesReceipt(t *testing.T) {
	ctx := context.Background()
	kv := &velocityRouteKV{Memory: authoritykv.NewMemory()}
	node := newTickFixture(t, kv)
	start := tickMover(t, node)
	request := velocityRouteRequest("no-hint", start, 1)
	if _, err := node.Command(ctx, request); err != nil {
		t.Fatal(err)
	}
	kv.assertCalls(t, 1, 1, 1)
	// The successful canonical command installed a local projection.
	if !node.hasLocalReplica(start.Authority.Entity) {
		t.Fatal("missing local routing hint")
	}
	request = velocityRouteRequest("hint", start, 2)
	if got, err := node.Command(ctx, request); err != nil || got != start.Authority {
		t.Fatalf("hinted command returned %+v, %v", got, err)
	}
	kv.assertCalls(t, 0, 1, 1)
	after := readTickMover(t, node, start.Authority.Entity)
	if after.State.Version != start.State.Version+1 || after.State.ViewVersion != start.State.ViewVersion ||
		after.State.Velocity != request.Command.Vector || node.known[start.Authority.Entity].revision != after.Revision {
		t.Fatalf("hinted mutation was not stored and projected: %+v", after)
	}
	if got, err := node.Command(ctx, request); err != nil || got != after.Authority {
		t.Fatalf("receipt with expired expected version returned %+v, %v", got, err)
	}
	kv.assertCalls(t, 0, 1, 0)
	request.Command.Vector.X++
	if _, err := node.Command(ctx, request); !errors.Is(err, authority.ErrOperationConflict) {
		t.Fatalf("receipt payload mismatch returned %v", err)
	}
	kv.assertCalls(t, 0, 1, 0)
}

func TestDurableVelocityHintReplaysOrRedirectsAfterMigration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kv := &velocityRouteKV{Memory: authoritykv.NewMemory()}
	fixture := newControlledHandoffCohort(t, ctx, kv, 1, true, 1)
	source, target := fixture.nodes[0], fixture.nodes[1]
	before := fixture.before[0]
	request := velocityRouteRequest("before-migration", before, before.State.Velocity.X)
	if _, err := source.Command(ctx, request); err != nil {
		t.Fatal(err)
	}
	kv.assertCalls(t, 0, 1, 1)
	stale := source.projection.Load()
	if err := fixture.tick(ctx, 0); err != nil {
		t.Fatal(err)
	}
	after := readTickMover(t, target, before.Authority.Entity)
	if !target.owns(after) || after.Authority.Epoch != before.Authority.Epoch+1 {
		t.Fatalf("fixture did not migrate authority: %+v", after)
	}
	// Simulate a thread selecting its routing hint before projection caught up.
	source.projection.Store(stale)
	beforePeerCalls := fixture.peerRequests.Load()
	if got, err := source.Command(ctx, request); err != nil || got != after.Authority {
		t.Fatalf("replay with stale projection returned %+v, %v", got, err)
	}
	kv.assertCalls(t, 0, 1, 0)
	if fixture.peerRequests.Load() != beforePeerCalls {
		t.Fatal("replay was forwarded despite its durable receipt")
	}
	request = velocityRouteRequest("after-migration", after, 3)
	if got, err := source.Command(ctx, request); err != nil || got != after.Authority {
		t.Fatalf("new command with stale projection returned %+v, %v", got, err)
	}
	kv.assertCalls(t, 1, 2, 1)
	if fixture.peerRequests.Load() != beforePeerCalls+1 {
		t.Fatal("new command was not forwarded exactly once")
	}
	if current := readTickMover(t, target, before.Authority.Entity); current.Authority != after.Authority ||
		current.Fencing != after.Fencing || current.State.Version != after.State.Version+1 || current.State.Velocity.X != 3 {
		t.Fatalf("canonical owner did not commit the forwarded input: %+v", current)
	}
}

func TestDurableVelocityHintReplaysOrReturnsNotFoundAfterDeletion(t *testing.T) {
	ctx := context.Background()
	kv := &velocityRouteKV{Memory: authoritykv.NewMemory()}
	node := newTickFixture(t, kv)
	start := tickMover(t, node)
	if err := node.install(start); err != nil {
		t.Fatal(err)
	}
	request := velocityRouteRequest("before-deletion", start, 1)
	if _, err := node.Command(ctx, request); err != nil {
		t.Fatal(err)
	}
	kv.assertCalls(t, 0, 1, 1)
	current := readTickMover(t, node, start.Authority.Entity)
	if _, err := node.store.Commit(ctx, node.identity(), current, authority.Update{State: current.State, Deleted: true}); err != nil {
		t.Fatal(err)
	}
	if got, err := node.Command(ctx, request); err != nil || got != start.Authority {
		t.Fatalf("receipt on tombstone returned %+v, %v", got, err)
	}
	kv.assertCalls(t, 0, 1, 0)
	request.ID = "after-deletion"
	if _, err := node.Command(ctx, request); !errors.Is(err, entity.ErrNotFound) {
		t.Fatalf("new command on tombstone returned %v", err)
	}
	kv.assertCalls(t, 1, 1, 0)
}

func TestDurableVelocityHintDoesNotRerouteUnknownResult(t *testing.T) {
	ctx := context.Background()
	kv := &velocityRouteKV{Memory: authoritykv.NewMemory()}
	node := newTickFixture(t, kv)
	start := tickMover(t, node)
	if err := node.install(start); err != nil {
		t.Fatal(err)
	}
	kv.loseAck.Store(true)
	request := velocityRouteRequest("lost-velocity", start, 4)
	if _, err := node.Command(ctx, request); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("ambiguous write was rerouted or resolved: %v", err)
	}
	kv.assertCalls(t, 0, 1, 1)
	after := readTickMover(t, node, start.Authority.Entity)
	if after.State.Version != start.State.Version+1 || after.State.Velocity != request.Command.Vector ||
		node.known[start.Authority.Entity].revision != start.Revision {
		t.Fatalf("unknown acknowledgement changed projection or lost the write: %+v", after)
	}
	if got, err := node.Command(ctx, request); err != nil || got != start.Authority {
		t.Fatalf("explicit retry returned %+v, %v", got, err)
	}
	kv.assertCalls(t, 0, 1, 0)
}

func TestDurableVelocityHintKeepsPublishedTopologyErrorPrecedence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kv := &velocityRouteKV{Memory: authoritykv.NewMemory()}
	fixture := newControlledHandoffCohort(t, ctx, kv, 1, true, 1)
	source := fixture.nodes[0]
	top, err := source.currentTopology(ctx)
	if err != nil {
		t.Fatal(err)
	}
	writeTopologyAdmission(t, ctx, kv, fixture.prefix, top.value, source.member.Cell)
	request := velocityRouteRequest("frozen-velocity", fixture.before[0], 4)
	request.Command.ExpectedVersion++
	if _, err := source.Command(ctx, request); !errors.Is(err, authority.ErrFrozen) {
		t.Fatalf("frozen layout returned %v", err)
	}
	kv.assertCalls(t, 0, 1, 0)
}
