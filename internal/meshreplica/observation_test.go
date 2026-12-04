package meshreplica

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"distributed_world_engine/protocol/mesh"
)

func observerOperation(now time.Time, id int, serial uint64) mesh.ObserverOperation {
	return mesh.ObserverOperation{ID: fmt.Sprintf("%032x", id), Serial: serial, ValidUntilUnixMS: now.Add(8 * time.Second).UnixMilli()}
}

func assertHeld(t *testing.T, cache *ObservationCache, regions, refs int) {
	t.Helper()
	gotRegions, gotRefs := cache.Counts()
	if gotRegions != regions || gotRefs != refs {
		t.Fatalf("retained regions/refs %d/%d, want %d/%d", gotRegions, gotRefs, regions, refs)
	}
}

func TestObservedCacheSharesCursorUntilLastReferenceLeaves(t *testing.T) {
	ctx := context.Background()
	clock := time.Unix(10, 0)
	var released, fetched []string
	cache := NewObservationCache(3, 2, 0, func(source RegionSource, id string) {
		if source.SupplierEndpoint != "http://supplier" {
			t.Fatalf("release lost supplier endpoint: %+v", source)
		}
		released = append(released, id)
	})
	cache.now = func() time.Time { return clock }
	feed := NewFeed("source-a", 8)
	publish(t, feed, testReplica(1, 1, 1))
	source := RegionSource{Key: "east/1", Version: 1, Revision: 11, SupplierEndpoint: "http://supplier"}
	selection := mesh.ReplicaRequest{Bounds: lineRegion(0, 4)}
	observe := func(id int, serial, after uint64) {
		t.Helper()
		attempt, err := cache.Begin(observerOperation(clock, id, serial))
		if err != nil {
			t.Fatal(err)
		}
		views, err := attempt.PullSelected(ctx, source, selection, func(_ context.Context, id string, until int64, req mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
			if len(id) != 32 || until != clock.Add(SupplierRequestLife).UnixMilli() {
				t.Fatalf("unbound supplier lease: %q until %d", id, until)
			}
			fetched = append(fetched, id)
			if req.After != after {
				t.Fatalf("source cursor after %d, want %d", req.After, after)
			}
			return feed.Frame(req)
		})
		if err != nil || len(views) != 1 || views[0].View.ID != 1 {
			t.Fatalf("views=%+v, %v", views, err)
		}
		if err := attempt.Commit(context.Background(), func(RegionSource) bool { return true }); err != nil {
			t.Fatal(err)
		}
	}
	observe(1, 1, 0)
	observe(2, 1, 1)
	assertHeld(t, cache, 1, 2)
	if err := cache.Release(context.Background(), observerOperation(clock, 1, 2)); err != nil {
		t.Fatal(err)
	}
	assertHeld(t, cache, 1, 1)
	if len(fetched) != 2 || fetched[0] != fetched[1] || len(released) != 0 {
		t.Fatalf("region did not share one supplier lease: fetched=%v released=%v", fetched, released)
	}
	// A successful query with no remote region also releases prior references.
	moved, err := cache.Begin(observerOperation(clock, 2, 2))
	if err != nil {
		t.Fatal(err)
	}
	if err := moved.Commit(context.Background(), func(RegionSource) bool { return true }); err != nil {
		t.Fatal(err)
	}
	assertHeld(t, cache, 0, 0)
	observe(2, 3, 0)
	assertHeld(t, cache, 1, 1)
	if len(fetched) != 3 || fetched[2] == fetched[0] || len(released) != 1 || released[0] != fetched[0] {
		t.Fatalf("last reference did not retire exactly the old supplier lease: fetched=%v released=%v", fetched, released)
	}
}

func TestObservedCacheRejectsInFlightCompletionAfterRelease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	now := time.Unix(100, 0)
	var released string
	cache := NewObservationCache(2, 1, 0, func(_ RegionSource, id string) { released = id })
	cache.now = func() time.Time { return now }
	source := RegionSource{Key: "east/1", SupplierEndpoint: "http://supplier"}
	selection := mesh.ReplicaRequest{Bounds: lineRegion(0, 4)}
	feed := NewFeed("source", 8)
	publish(t, feed, testReplica(1, 1, 1))
	old, err := cache.Begin(observerOperation(now, 1, 1))
	if err != nil {
		t.Fatal(err)
	}
	entered, unblocked, done := make(chan string, 1), make(chan struct{}), make(chan error, 1)
	go func() {
		_, err := old.PullSelected(ctx, source, selection, func(ctx context.Context, lease string, _ int64, req mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
			entered <- lease
			select {
			case <-ctx.Done():
				return mesh.ReplicaFrame{}, ctx.Err()
			case <-unblocked:
				return feed.Frame(req)
			}
		})
		done <- err
	}()
	var oldLease string
	select {
	case oldLease = <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	release := observerOperation(now, 1, 2)
	for range 2 {
		if err := cache.Release(context.Background(), release); err != nil {
			t.Fatal(err)
		}
	}
	assertHeld(t, cache, 0, 0)
	if oldLease == "" || released != oldLease {
		t.Fatalf("source lease not queued after release during transport: old=%q released=%q", oldLease, released)
	}
	if _, err := cache.Begin(observerOperation(now, 1, 1)); !errors.Is(err, ErrObservationStale) {
		t.Fatalf("released serial restarted: %v", err)
	}
	next, err := cache.Begin(observerOperation(now, 1, 3))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := next.PullSelected(ctx, source, selection, observedLocalFetch(feed)); err != nil {
		t.Fatal(err)
	}
	if err := next.Commit(context.Background(), func(RegionSource) bool { return true }); err != nil {
		t.Fatal(err)
	}
	if err := cache.Release(context.Background(), release); !errors.Is(err, ErrObservationStale) {
		t.Fatalf("prior release deleted a newer holder: %v", err)
	}
	if err := old.Commit(context.Background(), func(RegionSource) bool { return true }); !errors.Is(err, ErrObservationStale) {
		t.Fatalf("released observation committed: %v", err)
	}
	assertHeld(t, cache, 1, 1)
	close(unblocked)
	if err := <-done; !errors.Is(err, ErrObservationStale) {
		t.Fatalf("removed generation returned a late frame: %v", err)
	}
}

func TestObservedCacheExpiryCapacityAndSourceInvalidation(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(100, 0)
	cache := NewObservationCache(1, 1, 0, nil)
	cache.now = func() time.Time { return now }
	feed := NewFeed("source", 8)
	publish(t, feed, testReplica(1, 1, 1))
	source := RegionSource{Key: "east/1", Peer: mesh.Identity{Node: "east", Incarnation: "old"}, Version: 5, Revision: 100}
	attempt, err := cache.Begin(observerOperation(now, 1, 1))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := attempt.PullSelected(ctx, source, mesh.ReplicaRequest{Bounds: lineRegion(0, 4)}, observedLocalFetch(feed)); err != nil {
		t.Fatal(err)
	}
	if _, err := attempt.PullSelected(ctx, source, mesh.ReplicaRequest{Bounds: lineRegion(0, 5)}, observedLocalFetch(feed)); !errors.Is(err, ErrObservationLimit) {
		t.Fatalf("fully pinned budget accepted another region: %v", err)
	}
	if err := attempt.Commit(context.Background(), func(RegionSource) bool { return true }); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.Begin(observerOperation(now, 2, 1)); !errors.Is(err, ErrObservationLimit) {
		t.Fatalf("observer capacity did not hold: %v", err)
	}
	// Staging changes the storage revision while retaining the topology version.
	cache.Sweep(func(source RegionSource) bool { return source.Revision == 101 })
	assertHeld(t, cache, 0, 0)
	op := observerOperation(now, 1, 2)
	now = now.Add(ObservationTTL)
	cache.Sweep(nil)
	if _, err := cache.Begin(op); !errors.Is(err, ErrObservationStale) {
		t.Fatalf("expired request restored references: %v", err)
	}
	if _, err := cache.Begin(observerOperation(now, 2, 1)); err != nil {
		t.Fatalf("TTL did not reclaim observer cap: %v", err)
	}
}

func TestObservedCacheDiscardCanceledRefreshAndIdleGeneration(t *testing.T) {
	now := time.Unix(100, 0)
	cache := NewObservationCache(3, 1, 0, nil)
	cache.now = func() time.Time { return now }
	feed := NewFeed("source", 8)
	publish(t, feed, testReplica(1, 1, 1))
	source := RegionSource{Key: "east/1"}
	region := mesh.ReplicaRequest{Bounds: lineRegion(0, 4)}
	fetchWithAfter := func(after uint64) func(context.Context, string, int64, mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
		return func(_ context.Context, _ string, _ int64, req mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
			if req.After != after {
				t.Fatalf("cursor after=%d, want %d", req.After, after)
			}
			return feed.Frame(req)
		}
	}
	initial, err := cache.Begin(observerOperation(now, 1, 1))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := initial.PullSelected(context.Background(), source, region, fetchWithAfter(0)); err != nil {
		t.Fatal(err)
	}
	if err := initial.Commit(context.Background(), func(RegionSource) bool { return true }); err != nil {
		t.Fatal(err)
	}

	publish(t, feed, testReplica(1, 2, 2))
	attempt, err := cache.Begin(observerOperation(now, 1, 2))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, err = attempt.PullSelected(ctx, source, region, func(ctx context.Context, _ string, _ int64, req mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
		cancel()
		return fetchWithAfter(1)(ctx, "", 0, req)
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled refresh produced publishable data: %v", err)
	}
	attempt.Abort()
	next, err := cache.Begin(observerOperation(now, 2, 1))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := next.PullSelected(context.Background(), source, region, fetchWithAfter(1)); err != nil {
		t.Fatal(err)
	}
	// Reach the idle deadline without a timer callback. A new observer must
	// not share the expired in-flight or established references.
	now = now.Add(ObservationTTL)
	fresh, err := cache.Begin(observerOperation(now, 3, 1))
	if err != nil {
		t.Fatal(err)
	}
	if err := next.Commit(context.Background(), func(RegionSource) bool { return true }); !errors.Is(err, ErrObservationStale) {
		t.Fatalf("expired observation produced a publishable result: %v", err)
	}
	if _, err := fresh.PullSelected(context.Background(), source, region, fetchWithAfter(0)); err != nil {
		t.Fatal(err)
	}
}

func observedLocalFetch(feed *Feed) func(context.Context, string, int64, mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
	return func(_ context.Context, _ string, _ int64, request mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
		return feed.Frame(request)
	}
}

func TestObservationLifecycleTracksCommittedHolds(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(200, 0)
	cache := NewObservationCache(2, 2, 0, nil)
	cache.now = func() time.Time { return now }
	var transitions []ObservationTransition
	cache.CaptureLifecycle(func(_ context.Context, event ObservationTransition) {
		transitions = append(transitions, event)
	})
	feed := NewFeed("source", 8)
	publish(t, feed, testReplica(1, 1, 1))
	selection := mesh.ReplicaRequest{Bounds: lineRegion(0, 4)}
	first := RegionSource{Key: "east/1", Revision: 1}
	second := RegionSource{Key: "east/2", Revision: 2}
	attempt, err := cache.Begin(observerOperation(now, 1, 1))
	if err != nil {
		t.Fatal(err)
	}
	attempt.Abort()
	if len(transitions) != 0 {
		t.Fatalf("aborted attempt emitted lifecycle: %+v", transitions)
	}
	for _, step := range []struct {
		source RegionSource
		serial uint64
	}{{first, 2}, {first, 3}, {second, 4}} {
		attempt, err := cache.Begin(observerOperation(now, 1, step.serial))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := attempt.PullSelected(ctx, step.source, selection, observedLocalFetch(feed)); err != nil {
			t.Fatal(err)
		}
		if err := attempt.Commit(ctx, func(source RegionSource) bool { return source == step.source }); err != nil {
			t.Fatal(err)
		}
	}
	now = now.Add(ObservationTTL)
	cache.Sweep(nil)
	id := observerOperation(now, 1, 1).ID
	want := []ObservationTransition{
		{ID: id, Kind: ObservationEstablished},
		{ID: id, Kind: ObservationResynced, Reason: "supplier_scope_changed"},
		{ID: id, Kind: ObservationReleased, Reason: "expired"},
	}
	if len(transitions) != len(want) {
		t.Fatalf("unexpected lifecycle count %+v", transitions)
	}
	for i := range want {
		if transitions[i] != want[i] {
			t.Fatalf("lifecycle transition %d = %+v, want %+v", i, transitions[i], want[i])
		}
	}
}
