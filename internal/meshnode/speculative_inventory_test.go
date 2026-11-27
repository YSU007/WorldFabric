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
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type speculativeInventoryKV struct {
	*authoritykv.Memory
	gateRead  atomic.Bool
	loseWrite atomic.Bool
	captured  chan struct{}
	release   chan struct{}
}

func (kv *speculativeInventoryKV) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	rows, err := kv.Memory.GetMany(ctx, keys)
	if err == nil && len(keys) > 0 && strings.Contains(keys[0], "/records/") && kv.gateRead.Swap(false) {
		close(kv.captured)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-kv.release:
		}
	}
	return rows, err
}

func (kv *speculativeInventoryKV) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	ok, revision, err := kv.Memory.TransactRevision(ctx, checks, writes)
	if ok && err == nil && kv.loseWrite.Swap(false) {
		return false, 0, authoritykv.ErrResultUnknown
	}
	return ok, revision, err
}

func newSpeculativeInventoryFixture(t *testing.T) (*Node, *speculativeInventoryKV) {
	t.Helper()
	kv := &speculativeInventoryKV{
		Memory: authoritykv.NewMemory(), captured: make(chan struct{}), release: make(chan struct{}),
	}
	n := newTickFixtureWithWorkIndex(t, kv, true)
	n.config.DurableSpeculativeInventory = true
	return n, kv
}

func TestSpeculativeInventoryRetriesAfterProtectedCommand(t *testing.T) {
	for _, name := range []string{"acknowledged", "unknown"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			n, kv := newSpeculativeInventoryFixture(t)
			start := tickMover(t, n)
			kv.gateRead.Store(true)
			tick := make(chan error, 1)
			go func() { tick <- n.tick(ctx) }()
			select {
			case <-kv.captured:
			case <-ctx.Done():
				t.Fatalf("tick did not capture inventory: %v", ctx.Err())
			}

			kv.loseWrite.Store(name == "unknown")
			request := mesh.CommandRequest{
				ID: "velocity-crossing-inventory",
				Command: entity.Command{
					Target: start.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2},
				},
			}
			result := make(chan error, 1)
			go func() {
				_, err := n.Command(ctx, request)
				result <- err
			}()
			select {
			case err := <-result:
				if (name == "acknowledged" && err != nil) || (name == "unknown" && !errors.Is(err, authoritykv.ErrResultUnknown)) {
					t.Fatalf("protected write result: %v", err)
				}
			case <-ctx.Done():
				t.Fatalf("protected command was blocked during prefetch: %v", ctx.Err())
			}
			close(kv.release)
			select {
			case err := <-tick:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatalf("tick did not complete after invalidation: %v", ctx.Err())
			}
			current := readTickMover(t, n, start.Authority.Entity)
			if current.State.Version != start.State.Version+2 || current.State.Velocity != request.Command.Vector ||
				current.State.Position.X != .002 || n.known[current.Authority.Entity].revision != current.Revision {
				t.Fatalf("tick did not make one fresh motion step: %+v", current)
			}
			if n.motionGen.Load() != 1 || n.load.motionBatches.rows.Load() != 1 {
				t.Fatalf("wrong protected exit or motion count: %d %d", n.motionGen.Load(), n.load.motionBatches.rows.Load())
			}
			requireInventoryCounts(t, n, 1, 0, 1, 1)
			key, err := operationKey("command:", request.ID, request.Command)
			if err != nil {
				t.Fatal(err)
			}
			if found, err := n.store.LookupReceipt(ctx, start.Authority.Entity, *key); err != nil || !found {
				t.Fatalf("original operation has no durable receipt: %t, %v", found, err)
			}
			if _, err := n.Command(ctx, request); err != nil {
				t.Fatalf("identical command did not replay: %v", err)
			}
			if replayed := readTickMover(t, n, start.Authority.Entity); replayed.Revision != current.Revision {
				t.Fatal("original operation committed again")
			}
		})
	}
}

func TestSpeculativeInventoryCancellationReleasesBarrier(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	n, kv := newSpeculativeInventoryFixture(t)
	start := tickMover(t, n)
	kv.gateRead.Store(true)
	tick := make(chan error, 1)
	go func() { tick <- n.tick(ctx) }()
	select {
	case <-kv.captured:
	case <-ctx.Done():
		t.Fatalf("tick did not reach prefetch: %v", ctx.Err())
	}
	cancel()
	select {
	case err := <-tick:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled tick returned %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled prefetch did not exit")
	}
	if !n.motionMu.TryLock() {
		t.Fatal("canceled prefetch left the exclusive barrier locked")
	}
	n.motionMu.Unlock()
	if n.scopeRevision != 0 || n.projectedTopology.Load() != 0 || readTickMover(t, n, start.Authority.Entity).Revision != start.Revision {
		t.Fatal("canceled prefetch published or wrote motion")
	}
	requireInventoryCounts(t, n, 1, 0, 0, 0)
	if err := n.tick(context.Background()); err != nil {
		t.Fatalf("subsequent tick failed: %v", err)
	}
	current := readTickMover(t, n, start.Authority.Entity)
	if current.State.Position.X != .001 || current.State.Version != start.State.Version+1 {
		t.Fatalf("subsequent tick did not make its one step: %+v", current)
	}
	requireInventoryCounts(t, n, 2, 1, 0, 1)
}

func TestSpeculativeInventoryRejectsFenceChangedAfterSnapshot(t *testing.T) {
	ctx := context.Background()
	n, kv := newObservedTickFixture(t, "scoped")
	n.config.DurableSpeculativeInventory = true
	start := tickMover(t, n)
	layout := n.topology.Load().value
	kv.afterSnapshot = func(int64) {
		writeTopologyAdmission(t, ctx, kv, kv.prefix(), layout, n.member.Cell)
		writeTopologyAdmission(t, ctx, kv, kv.prefix(), layout)
	}
	if err := n.tick(ctx); !errors.Is(err, ErrTopologyChanging) {
		t.Fatalf("prefetch accepted a fence changed after the snapshot: %v", err)
	}
	if n.scopeRevision != 0 || n.projectedTopology.Load() != 0 || readTickMover(t, n, start.Authority.Entity).Revision != start.Revision {
		t.Fatal("rejected topology advanced the projection or motion")
	}
	requireInventoryCounts(t, n, 1, 0, 0, 1)
}

func TestSpeculativeInventoryRechecksStaticProjectionFence(t *testing.T) {
	ctx := context.Background()
	n, kv := newObservedTickFixture(t, "scoped")
	n.config.DurableSpeculativeInventory = true
	start, err := n.store.Create(ctx, n.identity(), entity.Spec{Kind: "stationary"})
	if err != nil {
		t.Fatal(err)
	}
	layout := n.topology.Load().value
	kv.afterCanonical = func(fused bool) {
		if !fused {
			t.Fatal("fixture did not capture the original topology in the prefetch")
		}
		writeTopologyAdmission(t, ctx, kv, kv.prefix(), layout, n.member.Cell)
		writeTopologyAdmission(t, ctx, kv, kv.prefix(), layout)
	}
	if err := n.tick(ctx); !errors.Is(err, ErrTopologyChanging) {
		t.Fatalf("static prefetch accepted an expired topology fence: %v", err)
	}
	if n.scopeRevision != 0 || n.projectedTopology.Load() != 0 || n.known[start.Authority.Entity].revision != 0 {
		t.Fatal("static prefetch published a projection under the expired fence")
	}
	requireInventoryCounts(t, n, 1, 0, 0, 1)
}

func requireInventoryCounts(t *testing.T, n *Node, prefetch, accepted, retry, hold uint64) {
	t.Helper()
	for stage, want := range [...]uint64{prefetch, accepted, retry, hold} {
		var count uint64
		for i := range n.load.inventory[stage].buckets {
			count += n.load.inventory[stage].buckets[i].Load()
		}
		if count != want {
			t.Fatalf("inventory stage %d sampled %d times, want %d", stage, count, want)
		}
	}
}
