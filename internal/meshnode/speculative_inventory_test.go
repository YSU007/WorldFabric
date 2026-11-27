package meshnode

import (
	"context"
	"errors"
	"os"
	"reflect"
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

type speculativeInventoryBackend interface {
	authoritykv.ScopedStore
	authoritykv.RevisionStore
}

type speculativeInventoryKV struct {
	speculativeInventoryBackend
	gateRead     atomic.Bool
	loseWrite    atomic.Bool
	lostRevision atomic.Int64
	captured     chan struct{}
	release      chan struct{}
}

func (kv *speculativeInventoryKV) ListRevisionWithPageSize(ctx context.Context, prefix string, pageSize int) ([]authoritykv.Value, int64, error) {
	if paged, ok := kv.speculativeInventoryBackend.(authoritykv.PagedStore); ok {
		return paged.ListRevisionWithPageSize(ctx, prefix, pageSize)
	}
	return kv.ListRevision(ctx, prefix)
}

func (kv *speculativeInventoryKV) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	rows, err := kv.speculativeInventoryBackend.GetMany(ctx, keys)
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
	ok, revision, err := kv.speculativeInventoryBackend.TransactRevision(ctx, checks, writes)
	if ok && err == nil && kv.loseWrite.Swap(false) {
		kv.lostRevision.Store(revision)
		return false, 0, authoritykv.ErrResultUnknown
	}
	return ok, revision, err
}

func newSpeculativeInventoryFixture(t *testing.T, backend speculativeInventoryBackend) (*Node, *speculativeInventoryKV) {
	t.Helper()
	kv := &speculativeInventoryKV{
		speculativeInventoryBackend: backend, captured: make(chan struct{}), release: make(chan struct{}),
	}
	n := newTickFixtureWithWorkIndex(t, kv, true)
	n.config.DurableSpeculativeInventory = true
	return n, kv
}

func TestSpeculativeInventoryRetriesAfterProtectedCommand(t *testing.T) {
	testSpeculativeInventoryRetriesAfterProtectedCommand(t, authoritykv.NewMemory())
}

func TestNativeSpeculativeInventoryRetriesAfterProtectedCommand(t *testing.T) {
	endpoints := os.Getenv("DWE_TEST_ETCD")
	if testing.Short() || endpoints == "" {
		t.Skip("set DWE_TEST_ETCD to an isolated etcd endpoint or comma-separated members")
	}
	backend, err := authoritykv.NewEtcd(strings.Split(endpoints, ","), nil)
	if err != nil {
		t.Fatal(err)
	}
	testSpeculativeInventoryRetriesAfterProtectedCommand(t, backend)
}

func testSpeculativeInventoryRetriesAfterProtectedCommand(t *testing.T, backend speculativeInventoryBackend) {
	t.Helper()
	for _, name := range []string{"acknowledged", "unknown"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			n, kv := newSpeculativeInventoryFixture(t, backend)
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
			protected := readTickMover(t, n, start.Authority.Entity)
			if protected.Revision <= start.Revision || protected.Authority != start.Authority || protected.Fencing != start.Fencing ||
				protected.State.Version != start.State.Version+1 || protected.State.ViewVersion != start.State.ViewVersion ||
				protected.State.Position != start.State.Position || protected.State.Velocity != request.Command.Vector {
				t.Fatalf("protected command did not commit exactly one fenced velocity change: %+v", protected)
			}
			lost := kv.lostRevision.Load()
			if (name == "unknown" && lost != protected.Revision) || (name == "acknowledged" && lost != 0) {
				t.Fatalf("acknowledgement gate witnessed revision %d for protected revision %d", lost, protected.Revision)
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
			if current.Authority != start.Authority || current.Fencing != start.Fencing || current.Revision <= protected.Revision ||
				current.State.Version != protected.State.Version+1 || current.State.ViewVersion != protected.State.ViewVersion+1 ||
				current.State.Velocity != request.Command.Vector || current.State.Position != (foundation.Vec2{X: .002}) ||
				n.known[current.Authority.Entity].revision != current.Revision {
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
			var receipts int
			if _, err := n.store.ReplayJournal(ctx, 0, func(entry authority.JournalEntry) error {
				if entry.Entity != start.Authority.Entity || entry.ID != key.ID || entry.Digest != key.Digest ||
					entry.Outcome != authority.Applied || entry.Revision != protected.Revision ||
					entry.Owner != start.Authority.Node || entry.Epoch != start.Authority.Epoch ||
					entry.Version != protected.State.Version || entry.ViewVersion != protected.State.ViewVersion ||
					!reflect.DeepEqual(entry.Effect, &request.Command) {
					t.Fatalf("unexpected protected command receipt: %+v", entry)
				}
				receipts++
				return nil
			}); err != nil || receipts != 1 {
				t.Fatalf("wanted one original receipt, got %d: %v", receipts, err)
			}
			t.Logf("protected revision %d, motion revision %d, original receipt revision %d",
				protected.Revision, current.Revision, protected.Revision)
		})
	}
}

func TestSpeculativeInventoryCancellationReleasesBarrier(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	n, kv := newSpeculativeInventoryFixture(t, authoritykv.NewMemory())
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
