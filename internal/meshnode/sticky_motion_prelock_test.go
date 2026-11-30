package meshnode

import (
	"context"
	"errors"
	"os"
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

type prelockStore interface {
	authoritykv.IdentifiedStore
	authoritykv.PrefixChangesStore
	authoritykv.RevisionStore
}

type prelockMemory struct{ *authoritykv.Memory }

func (m prelockMemory) ListIdentifiedPrefix(ctx context.Context, prefix string, _ int) (authoritykv.IdentifiedSnapshot, error) {
	rows, revision, err := m.ListRevision(ctx, prefix)
	return authoritykv.IdentifiedSnapshot{Values: rows, Revision: revision, ClusterID: 1}, err
}

func (m prelockMemory) GetManyWithIdentity(ctx context.Context, keys []string) (authoritykv.IdentifiedSnapshot, error) {
	rows, revision, err := m.ListRevision(ctx, "")
	snapshot := authoritykv.IdentifiedSnapshot{Revision: revision, ClusterID: 1}
	for _, key := range keys {
		for _, row := range rows {
			if row.Key == key {
				snapshot.Values = append(snapshot.Values, row)
				break
			}
		}
	}
	return snapshot, err
}

func (m prelockMemory) ListPrefixChanges(ctx context.Context, prefix string, after int64, limit int, keys []string) (authoritykv.PrefixChangesSnapshot, error) {
	snapshot, err := m.Memory.ListPrefixChanges(ctx, prefix, after, limit, keys)
	snapshot.ClusterID = 1
	return snapshot, err
}

type gatedPrelockKV struct {
	prelockStore
	gate         atomic.Bool
	readErr      error
	loseWrite    atomic.Bool
	lostRevision atomic.Int64
	captured     chan string
	release      chan struct{}
}

func (kv *gatedPrelockKV) GetManyWithIdentity(ctx context.Context, keys []string) (authoritykv.IdentifiedSnapshot, error) {
	snapshot, err := kv.prelockStore.GetManyWithIdentity(ctx, keys)
	if err != nil || !kv.gate.Load() {
		return snapshot, err
	}
	for _, key := range keys {
		prefix, _, canonical := strings.Cut(key, "/motion-records/v1/")
		if canonical && kv.gate.Swap(false) {
			kv.captured <- prefix + "/"
			select {
			case <-ctx.Done():
				return authoritykv.IdentifiedSnapshot{}, ctx.Err()
			case <-kv.release:
			}
			if kv.readErr != nil {
				return authoritykv.IdentifiedSnapshot{}, kv.readErr
			}
			break
		}
	}
	return snapshot, err
}

func (kv *gatedPrelockKV) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	applied, rev, err := kv.prelockStore.TransactRevision(ctx, checks, writes)
	if applied && err == nil && kv.loseWrite.Swap(false) {
		kv.lostRevision.Store(rev)
		return false, 0, authoritykv.ErrResultUnknown
	}
	return applied, rev, err
}

func newStickyPrelockFixture(t *testing.T, backend prelockStore) (*Node, *gatedPrelockKV) {
	t.Helper()
	kv := &gatedPrelockKV{prelockStore: backend, captured: make(chan string, 1), release: make(chan struct{})}
	n := newTickFixtureWithStorage(t, kv, true, true)
	n.config.StickyMotionMarkerDelta = true
	n.config.StickyMotionPrelockRead = true
	return n, kv
}

func gateStickyPrelockTick(t *testing.T, ctx context.Context, n *Node, kv *gatedPrelockKV) (string, <-chan error) {
	t.Helper()
	kv.gate.Store(true)
	result := make(chan error, 1)
	go func() { result <- n.tick(ctx) }()
	select {
	case prefix := <-kv.captured:
		return prefix, result
	case err := <-result:
		t.Fatalf("tick completed before capturing the compact inventory: %v", err)
	case <-ctx.Done():
		t.Fatalf("tick did not capture the compact inventory: %v", ctx.Err())
	}
	return "", nil
}

func stickyPrelockTickResult(t *testing.T, ctx context.Context, result <-chan error) error {
	t.Helper()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		t.Fatalf("tick did not complete: %v", ctx.Err())
		return nil
	}
}

func requirePrelockCounts(t *testing.T, n *Node, read, adopted, fallback, hold uint64) {
	t.Helper()
	for phase, want := range [prelockPhaseCount]uint64{read, adopted, fallback, hold} {
		var count uint64
		for i := range n.load.motionPrelock[phase].buckets {
			count += n.load.motionPrelock[phase].buckets[i].Load()
		}
		if count != want {
			t.Fatalf("pre-lock phase %d counted %d attempts, want %d", phase, count, want)
		}
	}
}

func TestStickyMotionPrelockResamplesAfterProtectedCommand(t *testing.T) {
	testStickyMotionPrelockResamplesAfterProtectedCommand(t, prelockMemory{authoritykv.NewMemory()})
}

func TestNativeStickyMotionPrelockResamplesAfterProtectedCommand(t *testing.T) {
	endpoints := os.Getenv("DWE_TEST_ETCD")
	if testing.Short() || endpoints == "" {
		t.Skip("set DWE_TEST_ETCD to an isolated etcd endpoint or comma-separated members")
	}
	backend, err := authoritykv.NewEtcd(strings.Split(endpoints, ","), nil)
	if err != nil {
		t.Fatal(err)
	}
	testStickyMotionPrelockResamplesAfterProtectedCommand(t, backend)
}

func testStickyMotionPrelockResamplesAfterProtectedCommand(t *testing.T, backend prelockStore) {
	t.Helper()
	for _, unknown := range []bool{false, true} {
		name := "acknowledged"
		if unknown {
			name = "unknown"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			n, kv := newStickyPrelockFixture(t, backend)
			start := tickMover(t, n)
			_, tick := gateStickyPrelockTick(t, ctx, n, kv)
			if !n.motionMu.TryLock() {
				t.Fatal("inventory capture held the exclusive motion barrier")
			}
			n.motionMu.Unlock()

			kv.loseWrite.Store(unknown)
			request := mesh.CommandRequest{ID: "velocity-crossing-prelock", Command: entity.Command{
				Target: start.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2},
			}}
			_, err := n.Command(ctx, request)
			if (unknown && !errors.Is(err, authoritykv.ErrResultUnknown)) || (!unknown && err != nil) {
				t.Fatalf("protected command outcome: %v", err)
			}
			changed := readTickMover(t, n, start.Authority.Entity)
			if changed.Authority != start.Authority || changed.Fencing != start.Fencing ||
				changed.Revision <= start.Revision || changed.State.Version != start.State.Version+1 ||
				changed.State.Position != start.State.Position || changed.State.Velocity != request.Command.Vector {
				t.Fatalf("protected command did not commit one velocity change: %+v", changed)
			}
			if lost := kv.lostRevision.Load(); (unknown && lost != changed.Revision) || (!unknown && lost != 0) {
				t.Fatalf("injected acknowledgement revision %d differs from expectation for %d", lost, changed.Revision)
			}

			close(kv.release)
			if err := stickyPrelockTickResult(t, ctx, tick); err != nil {
				t.Fatal(err)
			}
			requirePrelockCounts(t, n, 1, 0, 1, 1)
			current := readTickMover(t, n, start.Authority.Entity)
			if current.Authority != changed.Authority || current.Fencing != changed.Fencing ||
				current.Revision <= changed.Revision || current.State.Version != changed.State.Version+1 ||
				current.State.ViewVersion != changed.State.ViewVersion+1 || current.State.Velocity != request.Command.Vector ||
				current.State.Position != (foundation.Vec2{X: .002}) || n.known[current.Authority.Entity].revision != current.Revision {
				t.Fatalf("locked resample missed the fresh velocity or repeated the motion: %+v", current)
			}
			if n.motionGeneration.Load() != 1 || n.load.motionBatches.rows.Load() != 1 {
				t.Fatal("wanted one protected exit and one motion step")
			}
			key, err := operationKey("command:", request.ID, request.Command)
			if err != nil {
				t.Fatal(err)
			}
			if found, err := n.store.LookupReceipt(ctx, start.Authority.Entity, *key); err != nil || !found {
				t.Fatalf("original command receipt: found=%t error=%v", found, err)
			}
			if _, err := n.Command(ctx, request); err != nil {
				t.Fatalf("identical command did not replay: %v", err)
			}
			if replayed := readTickMover(t, n, start.Authority.Entity); replayed.Revision != current.Revision {
				t.Fatal("identical command committed again")
			}
		})
	}
}

func TestStickyMotionPrelockCancelAndReadFallback(t *testing.T) {
	for _, cancelRead := range []bool{false, true} {
		name := "read error"
		if cancelRead {
			name = "canceled"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			n, kv := newStickyPrelockFixture(t, prelockMemory{authoritykv.NewMemory()})
			start := tickMover(t, n)
			kv.readErr = authoritykv.ErrUnavailable
			_, tick := gateStickyPrelockTick(t, ctx, n, kv)
			if cancelRead {
				cancel()
				wait, stopWait := context.WithTimeout(context.Background(), time.Second)
				defer stopWait()
				if err := stickyPrelockTickResult(t, wait, tick); !errors.Is(err, context.Canceled) {
					t.Fatalf("canceled tick returned %v", err)
				}
				if !n.motionMu.TryLock() {
					t.Fatal("canceled inventory left the exclusive lock held")
				}
				n.motionMu.Unlock()
				requirePrelockCounts(t, n, 1, 0, 0, 0)
				if n.scopeRevision != 0 || n.projectedTopology.Load() != 0 || readTickMover(t, n, start.Authority.Entity).Revision != start.Revision {
					t.Fatal("canceled sample advanced motion or published a projection")
				}
				if err := n.tick(context.Background()); err != nil {
					t.Fatal(err)
				}
				requirePrelockCounts(t, n, 2, 1, 0, 1)
			} else {
				close(kv.release)
				if err := stickyPrelockTickResult(t, ctx, tick); err != nil {
					t.Fatal(err)
				}
				requirePrelockCounts(t, n, 1, 0, 1, 1)
			}
			current := readTickMover(t, n, start.Authority.Entity)
			if current.State.Position.X != .001 || current.State.Version != start.State.Version+1 {
				t.Fatalf("one exact motion step expected: %+v", current)
			}
		})
	}
}

func TestStickyMotionPrelockValidatesChangedTopology(t *testing.T) {
	for _, moving := range []bool{false, true} {
		name := "stationary"
		if moving {
			name = "moving"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			n, kv := newStickyPrelockFixture(t, prelockMemory{authoritykv.NewMemory()})
			spec := entity.Spec{Kind: "fixture"}
			if moving {
				spec.Velocity.X = 1
			}
			start, err := n.store.Create(ctx, n.identity(), spec)
			if err != nil {
				t.Fatal(err)
			}
			prefix, tick := gateStickyPrelockTick(t, ctx, n, kv)
			topologyKey := prefix + "topology"
			row, found, err := kv.Get(ctx, topologyKey)
			if err != nil || !found {
				t.Fatalf("read compact topology: found=%t error=%v", found, err)
			}
			applied, revision, err := kv.TransactRevision(ctx, []authoritykv.Check{{Key: topologyKey, Revision: row.Revision}},
				[]authoritykv.Write{{Key: topologyKey, Data: row.Data}})
			if err != nil || !applied || revision <= row.Revision {
				t.Fatalf("advance topology fence: applied=%t revision=%d error=%v", applied, revision, err)
			}
			close(kv.release)
			err = stickyPrelockTickResult(t, ctx, tick)
			if moving {
				if !errors.Is(err, authority.ErrFenced) && !errors.Is(err, ErrTopologyChanging) {
					t.Fatalf("expired motion fence returned %v", err)
				}
				requirePrelockCounts(t, n, 1, 1, 0, 1)
			} else {
				// Retaining the same bytes at a higher revision violates the
				// fixed compact topology's creation-revision fence.
				if !errors.Is(err, authority.ErrPlacementMode) {
					t.Fatalf("projection did not reject a rewritten fixed topology: %v", err)
				}
				requirePrelockCounts(t, n, 1, 0, 1, 1)
			}
			if n.scopeRevision != 0 || n.projectedTopology.Load() != 0 || readTickMover(t, n, start.Authority.Entity).Revision != start.Revision {
				t.Fatal("changed topology advanced motion or published a projection")
			}
		})
	}
}

func TestStickyMotionPrelockUnknownMotionIsNotRetried(t *testing.T) {
	ctx := context.Background()
	n, kv := newStickyPrelockFixture(t, prelockMemory{authoritykv.NewMemory()})
	start := tickMover(t, n)
	kv.loseWrite.Store(true)
	if err := n.tick(ctx); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("ambiguous motion result: %v", err)
	}
	requirePrelockCounts(t, n, 1, 1, 0, 1)
	committed := readTickMover(t, n, start.Authority.Entity)
	if committed.Revision != kv.lostRevision.Load() || committed.State.Position.X != .001 || committed.State.Version != start.State.Version+1 ||
		n.load.motionBatches.unknown.Load() != 1 || n.load.motionBatches.rows.Load() != 0 {
		t.Fatalf("ambiguous result did not commit exactly one known-to-storage step: %+v", committed)
	}
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	next := readTickMover(t, n, start.Authority.Entity)
	if next.State.Position.X != .002 || next.State.Version != committed.State.Version+1 {
		t.Fatalf("subsequent tick did not make one fresh step: %+v", next)
	}
}
