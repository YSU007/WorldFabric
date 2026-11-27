package meshnode

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type guardedMotionKV struct {
	*authoritykv.Memory
	committed chan struct{}
	dropAck   bool
	fused     int
	withGuard int
	writes    int
}

func (kv *guardedMotionKV) ListWithExact(ctx context.Context, prefix string, maxRows int, keys []string) (
	[]authoritykv.Value, []authoritykv.Value, int64, error,
) {
	kv.fused++
	for _, key := range keys {
		if strings.Contains(key, "/receipts/") {
			kv.withGuard++
		}
	}
	return kv.Memory.ListWithExact(ctx, prefix, maxRows, keys)
}

func (kv *guardedMotionKV) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	kv.writes++
	ok, revision, err := kv.Memory.TransactRevision(ctx, checks, writes)
	for _, write := range writes {
		if err == nil && ok && strings.Contains(write.Key, "/receipts/") {
			close(kv.committed)
			if kv.dropAck {
				return false, 0, authoritykv.ErrResultUnknown
			}
			break
		}
	}
	return ok, revision, err
}

func TestDurableGuardedMotionUsesSameSnapshotAndAcknowledgesProjection(t *testing.T) {
	for _, drop := range []bool{false, true} {
		name := "published"
		if drop {
			name = "lost-ack"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			kv := &guardedMotionKV{Memory: authoritykv.NewMemory(), committed: make(chan struct{}), dropAck: drop}
			node := newTickFixtureWithWorkIndex(t, kv, true)
			node.config.FusedWorkTickRead = true
			node.guardedMotion = new(guardedMotionQueue)
			guarded, err := node.store.Create(ctx, node.identity(), entity.Spec{
				Kind: "mover", Velocity: foundation.Vec2{X: 1},
				Components: map[string]entity.Component{"health": {Public: true, Data: []byte("4")}},
			})
			if err != nil {
				t.Fatal(err)
			}
			plain := tickMover(t, node)
			if err := node.tick(ctx); err != nil {
				t.Fatal(err)
			}
			baseline := readTickMover(t, node, guarded.Authority.Entity)
			operation := entity.Command{Target: guarded.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2}}
			key, err := operationKey("command:", "guarded-motion", operation)
			if err != nil {
				t.Fatal(err)
			}
			condition := entity.PublicUintCondition{Kind: "mover", Key: "health", NonZero: true}
			input, err := node.guardedMotion.enqueue(ctx, authority.GuardedMotionCommand{Command: operation, Key: *key, Condition: condition})
			if err != nil {
				t.Fatal(err)
			}
			kv.fused, kv.withGuard, kv.writes = 0, 0, 0
			node.projectionMu.Lock()
			tickResult := make(chan error, 1)
			go func() { tickResult <- node.tick(ctx) }()
			select {
			case <-kv.committed:
			case err := <-tickResult:
				node.projectionMu.Unlock()
				t.Fatalf("tick returned before combined commit: %v", err)
			case <-time.After(2 * time.Second):
				node.projectionMu.Unlock()
				t.Fatal("tick did not commit the proved guard")
			}
			if !drop {
				select {
				case <-input.done:
					node.projectionMu.Unlock()
					t.Fatal("successful command escaped before its projection could be published")
				default:
				}
			}
			node.projectionMu.Unlock()
			select {
			case err := <-tickResult:
				if errors.Is(err, authoritykv.ErrResultUnknown) != drop || (err != nil && !drop) {
					t.Fatalf("wrong tick result: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("tick did not finish publication")
			}
			reply := node.guardedMotion.wait(input, 0, func(context.Context, authority.GuardedMotionCommand) (mesh.Authority, error) {
				t.Fatal("published or uncertain input reached scalar fallback")
				return mesh.Authority{}, nil
			})
			if errors.Is(reply.err, authoritykv.ErrResultUnknown) != drop || (reply.err != nil && !drop) {
				t.Fatalf("wrong input result: %+v", reply)
			}
			current := readTickMover(t, node, guarded.Authority.Entity)
			plainState := readTickMover(t, node, plain.Authority.Entity)
			if kv.fused != 1 || kv.withGuard != 1 || kv.writes != 1 || current.Revision != plainState.Revision ||
				current.Authority != guarded.Authority || current.State.Position.X != .003 || plainState.State.Position.X != .002 {
				t.Fatalf("tick did not use one fused read and one shared commit: fused=%d guard=%d writes=%d, state=%+v",
					kv.fused, kv.withGuard, kv.writes, current.State)
			}
			found, err := node.store.LookupReceipt(ctx, guarded.Authority.Entity, *key)
			if !found || err != nil {
				t.Fatalf("individual receipt missing: %t %v", found, err)
			}
			projected := node.known[guarded.Authority.Entity].revision
			if (drop && projected != baseline.Revision) || (!drop && (projected != current.Revision || reply.owner != current.Authority)) {
				t.Fatalf("wrong projection revision %d for durable revision %d, lost ack=%t", projected, current.Revision, drop)
			}
		})
	}
}
