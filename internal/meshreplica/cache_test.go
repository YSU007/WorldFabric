package meshreplica

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/protocol/mesh"
)

func TestCacheConvergesAcrossTransportLossAndRestart(t *testing.T) {
	ctx := context.Background()
	region := lineRegion(0, 4)
	cache := NewCache(4, 0)
	initial := NewFeed("boot-a", 1)
	publish(t, initial, testReplica(1, 4, 1))
	if got, err := cache.Pull(ctx, "node/boot-a/cell", region, localFetch(initial)); err != nil ||
		len(got) != 1 || got[0].View.ID != 1 {
		t.Fatalf("initial pull = %v, %v", got, err)
	}
	disconnected := errors.New("transport disconnected")
	if got, err := cache.Pull(ctx, "node/boot-a/cell", region, func(_ context.Context, req mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
		if req.Generation != "boot-a" || req.After != 1 {
			t.Errorf("unexpected disconnected request: %+v", req)
		}
		return mesh.ReplicaFrame{}, disconnected
	}); !errors.Is(err, disconnected) || got != nil {
		t.Fatalf("disconnected pull = %v, %v", got, err)
	}
	publish(t, initial, testReplica(1, 5, 3), testReplica(2, 1, 2))
	publish(t, initial, testReplica(2, 2, 2))
	if got, err := cache.Pull(ctx, "node/boot-a/cell", region, func(_ context.Context, req mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
		frame, err := initial.Frame(req)
		if req.Generation != "boot-a" || req.After != 1 || !frame.Reset {
			t.Errorf("reconnect did not use known cursor and fall back to reset: %+v / %+v", req, frame)
		}
		return frame, err
	}); err != nil || len(got) != 1 || got[0].View.ID != 2 {
		t.Fatalf("reconnected pull = %v, %v", got, err)
	}
	restarted := NewFeed("boot-b", 1)
	publish(t, restarted, testReplica(1, 1, 3))
	if got, err := cache.Pull(ctx, "node/boot-b/cell", region, func(_ context.Context, req mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
		if req.Generation != "" || req.After != 0 {
			t.Errorf("new incarnation reused old cursor: %+v", req)
		}
		return restarted.Frame(req)
	}); err != nil || len(got) != 1 || got[0].View.ID != 1 || got[0].View.Version != 1 {
		t.Fatalf("new incarnation pull = %v, %v", got, err)
	}
	// A server can change its feed generation while retaining the discovery key.
	if got, err := cache.Pull(ctx, "node/boot-a/cell", region, localFetch(restarted)); err != nil ||
		len(got) != 1 || got[0].View.ID != 1 {
		t.Fatalf("new feed generation under the same key = %v, %v", got, err)
	}
}

func TestCacheRejectsCorruptAndOutOfOrderFramesAtomically(t *testing.T) {
	ctx := context.Background()
	region := lineRegion(0, 4)
	cache := NewCache(4, 0)
	feed := NewFeed("a", 2)
	old := testReplica(1, 1, 1)
	publish(t, feed, old)
	if _, err := cache.Pull(ctx, "node/a/cell", region, localFetch(feed)); err != nil {
		t.Fatal(err)
	}

	newer := testReplica(1, 2, 2)
	corrupt := mesh.ReplicaFrame{
		Generation: "a", Base: 1, Sequence: 2,
		Changes: []mesh.ReplicaChange{{ID: 1, Replica: &newer}, {ID: 1}},
	}
	got, err := cache.Pull(ctx, "node/a/cell", region, constantFrame(corrupt))
	if got != nil || !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("corrupt delta = %v, %v", got, err)
	}
	older := mesh.ReplicaFrame{Generation: "a", Reset: true}
	if _, err := cache.Pull(ctx, "node/a/cell", region, constantFrame(older)); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("out-of-order reset: %v", err)
	}
	got, err = cache.Pull(ctx, "node/a/cell", region, func(_ context.Context, req mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
		if req.Generation != "" || req.After != 0 {
			t.Errorf("malformed frame must force a fresh request: %+v", req)
		}
		return feed.Frame(req)
	})
	if err != nil || len(got) != 1 || got[0].View.Position != old.View.Position {
		t.Fatalf("failed frame changed the old baseline: %v, %v", got, err)
	}

	wrongBase := mesh.ReplicaFrame{Generation: "a", Base: 7, Sequence: 8}
	if _, err := cache.Pull(ctx, "node/a/cell", region, constantFrame(wrongBase)); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("wrong delta base: %v", err)
	}
}

func TestCacheScopesRegionsEvictsAndOwnsCopies(t *testing.T) {
	ctx := context.Background()
	cache := NewCache(2, time.Hour)
	regionA, regionB := lineRegion(0, 2), lineRegion(4, 6)
	feed := NewFeed("a", 2)
	entityA := testReplica(1, 1, 1)
	entityA.View.Components = map[string][]byte{"appearance": {4}}
	publish(t, feed, entityA, testReplica(2, 1, 5))

	calls := 0
	fetch := func(_ context.Context, req mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
		calls++
		if req.Generation != "" || req.After != 0 {
			t.Errorf("evicted or new scope started with cursor: %+v", req)
		}
		return feed.Frame(req)
	}
	pull := func(source string, area foundation.Bounds, want foundation.EntityID) []ghost.Replica {
		t.Helper()
		got, err := cache.Pull(ctx, source, area, fetch)
		if err != nil || len(got) != 1 || got[0].View.ID != want {
			t.Fatalf("pull %s %v = %v, %v", source, area, got, err)
		}
		return got
	}
	first := pull("node/a/cell", regionA, 1)
	first[0].View.Components["appearance"][0] = 9
	pull("node/a/cell", regionB, 2)
	second := pull("node/a/cell", regionA, 1)
	if second[0].View.Components["appearance"][0] != 4 || calls != 2 {
		t.Fatalf("shared entry calls=%d replicas=%v", calls, second)
	}
	pull("node/b/cell", regionA, 1)
	pull("node/a/cell", regionB, 2)
	if calls != 4 || len(cache.entries) != 2 {
		t.Fatalf("fetches = %d, tracked regions = %d", calls, len(cache.entries))
	}
}

func TestCacheCoalescesInFlightFetchAndAllowsWaiterCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cache := NewCache(1, 0)
	region := lineRegion(0, 2)
	feed := NewFeed("a", 1)
	publish(t, feed, testReplica(1, 1, 1))
	var calls atomic.Int64
	started, release := make(chan struct{}), make(chan struct{})
	fetch := func(ctx context.Context, req mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		select {
		case <-release:
			return feed.Frame(req)
		case <-ctx.Done():
			return mesh.ReplicaFrame{}, ctx.Err()
		}
	}
	type result struct {
		replicas []ghost.Replica
		err      error
	}
	pull := func(wait context.Context) <-chan result {
		out := make(chan result, 1)
		go func() {
			views, err := cache.Pull(wait, "node/a/cell", region, fetch)
			out <- result{views, err}
		}()
		return out
	}
	leader := pull(ctx)
	await(t, ctx, started)
	if _, err := cache.Pull(ctx, "node/a/cell", lineRegion(5, 8), fetch); !errors.Is(err, ErrCacheCapacity) {
		t.Fatalf("second scope should hit pinned capacity: %v", err)
	}
	cancelContext, cancelWait := context.WithCancel(ctx)
	cancelled := signalContext{Context: cancelContext, waiting: make(chan struct{})}
	cancelledResult := pull(cancelled)
	await(t, ctx, cancelled.waiting)
	cancelWait()
	if got := <-cancelledResult; !errors.Is(got.err, context.Canceled) {
		t.Fatalf("waiter cancellation = %+v", got)
	}
	other := signalContext{Context: ctx, waiting: make(chan struct{})}
	waiter := pull(other)
	await(t, ctx, other.waiting)
	close(release)
	for _, done := range []<-chan result{leader, waiter} {
		if got := <-done; got.err != nil || len(got.replicas) != 1 || got.replicas[0].View.ID != 1 {
			t.Fatalf("coalesced result = %+v", got)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("shared pull made %d fetches", calls.Load())
	}
}

func FuzzFeedAndCacheConverge(f *testing.F) {
	f.Add([]byte{0, 0, 4, 2, 5, 9, 7, 4, 7, 22, 92, 3}, uint8(2), int8(-4), int8(4))
	f.Add([]byte{11, 1, 7, 1, 22, 3, 6, 2}, uint8(3), int8(-8), int8(6))
	f.Fuzz(func(t *testing.T, ops []byte, gap uint8, a, b int8) {
		feed := NewFeed("a", 2)
		cache := NewCache(1, 0)
		reg := lineRegion(float64(min(a, b)), float64(max(a, b)))
		state := make(replicaSet)
		versions := make(map[foundation.EntityID]foundation.Version)
		check := func() {
			t.Helper()
			got, err := cache.Pull(context.Background(), "node/a/cell", reg, localFetch(feed))
			if err != nil {
				t.Fatal(err)
			}
			want := make([]ghost.Replica, 0)
			for _, item := range state {
				x := item.View.Position.X
				if x >= reg.Min.X && x <= reg.Max.X {
					want = append(want, item)
				}
			}
			slices.SortFunc(want, func(a, b ghost.Replica) int {
				return int(a.View.ID) - int(b.View.ID)
			})
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("replicas = %v, direct region scan = %v", got, want)
			}
		}
		check()
		for i := 0; i+1 < min(len(ops), 128); i += 2 {
			id := foundation.EntityID(ops[i]%5 + 1)
			if ops[i]%4 == 0 {
				delete(state, id)
			} else {
				versions[id]++
				state[id] = testReplica(id, versions[id], float64(int8(ops[i+1])))
			}
			publish(t, feed, slices.Collect(maps.Values(state))...)
			if (i/2)%int(gap%6+1) == 0 {
				check()
			}
		}
		check()
	})
}

type signalContext struct {
	context.Context
	waiting chan struct{}
}

func (c signalContext) Done() <-chan struct{} {
	close(c.waiting)
	return c.Context.Done()
}

func await(t *testing.T, ctx context.Context, waiting <-chan struct{}) {
	t.Helper()
	select {
	case <-waiting:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func localFetch(feed *Feed) func(context.Context, mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
	return func(_ context.Context, req mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
		return feed.Frame(req)
	}
}

func constantFrame(frame mesh.ReplicaFrame) func(context.Context, mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
	return func(context.Context, mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
		return frame, nil
	}
}

func TestCandidateCacheKeepsRegionAndKindBaselinesSeparate(t *testing.T) {
	ctx := context.Background()
	feed := NewFeed("camera", 4)
	cache := NewCache(4, 0)
	army := testReplica(1, 1, -8)
	army.View.Kind = "troop"
	publish(t, feed, army, testReplica(2, 1, 1), testReplica(3, 1, 4), testReplica(4, 1, 9))
	window := lineRegion(0, 10)
	regions := []foundation.Bounds{lineRegion(0, 2), lineRegion(8, 10)}
	selection := mesh.ReplicaRequest{Bounds: window, Regions: regions, GlobalKind: "troop"}
	assertIDs := func(req mesh.ReplicaRequest, expected []foundation.EntityID) {
		t.Helper()
		views, err := cache.PullSelected(ctx, "same-source", req, localFetch(feed))
		if err != nil {
			t.Fatal(err)
		}
		var ids []foundation.EntityID
		for _, view := range views {
			ids = append(ids, view.View.ID)
		}
		if !slices.Equal(ids, expected) {
			t.Fatalf("selection %+v returned %v, want %v", req, ids, expected)
		}
	}
	assertIDs(selection, []foundation.EntityID{1, 2, 4})
	assertIDs(mesh.ReplicaRequest{Bounds: window}, []foundation.EntityID{2, 3, 4})
	changedRegions := selection
	changedRegions.Regions = []foundation.Bounds{lineRegion(0, 5), lineRegion(8, 10)}
	assertIDs(changedRegions, []foundation.EntityID{1, 2, 3, 4})

	// Deleting a globally selected entity outside the viewport must still
	// emit a tombstone. A static entity entering the gap leaves this scope.
	publish(t, feed, testReplica(2, 2, 6), testReplica(3, 2, 1), testReplica(4, 1, 9))
	assertIDs(selection, []foundation.EntityID{3, 4})
	assertIDs(mesh.ReplicaRequest{Bounds: window}, []foundation.EntityID{2, 3, 4})
}

func TestChunkCoverageCacheDoesNotReuseDifferentBits(t *testing.T) {
	ctx := context.Background()
	feed := NewFeed("camera", 4)
	publish(t, feed, testReplica(1, 1, -2), testReplica(2, 1, 2))
	cache := NewCache(4, time.Minute)
	for index, coord := range []foundation.GridCoord{{X: -1}, {}} {
		mask, err := interest.NewChunkCoverage(foundation.GridCoord{X: -1}, foundation.GridCoord{}, 4)
		if err != nil {
			t.Fatal(err)
		}
		if err := mask.Set(coord, coord); err != nil {
			t.Fatal(err)
		}
		req := mesh.ReplicaRequest{Bounds: lineRegion(-4, 4), ChunkCoverage: mask}
		views, err := cache.PullSelected(ctx, "same-source", req, localFetch(feed))
		if err != nil || len(views) != 1 || views[0].View.ID != foundation.EntityID(index+1) {
			t.Fatalf("cached result crossed mask scope: mask=%+v views=%+v err=%v", mask, views, err)
		}
	}
}
