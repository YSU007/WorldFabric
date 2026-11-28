package meshreplica

import (
	"context"
	"testing"
	"time"

	"distributed_world_engine/protocol/mesh"
)

func TestFreshBoundaryRectangleRequiresCompleteCurrentCommittedHold(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	cache := NewObservationCache(1, 1, time.Second, nil)
	cache.now = func() time.Time { return now }
	source := RegionSource{Key: "east", Peer: mesh.Identity{Node: "east", Incarnation: "old"}, Version: 5, Revision: 9}
	feed := NewFeed("old", 4)
	publish(t, feed, testReplica(1, 1, 1), testReplica(2, 1, 2))
	retained := lineRegion(0, 3)
	want := lineRegion(0, 1)
	operation := observerOperation(now, 1, 1)
	attempt, err := cache.Begin(operation)
	if err != nil {
		t.Fatal(err)
	}
	defer attempt.Abort()
	if _, err := attempt.PullSelected(ctx, source, mesh.ReplicaRequest{Bounds: retained}, observedLocalFetch(feed)); err != nil {
		t.Fatal(err)
	}
	if _, ok := cache.FreshRectangle(operation.ID, source, retained, want); ok {
		t.Fatal("tentative strip returned before commit")
	}
	if err := attempt.Commit(ctx, func(proof RegionSource) bool { return proof == source }); err != nil {
		t.Fatal(err)
	}
	now = time.Now() // The cache timestamps accepted supplier transport on the real clock.
	rows, ok := cache.FreshRectangle(operation.ID, source, retained, want)
	if !ok || len(rows) != 1 || rows[0].View.ID != 1 {
		t.Fatalf("fresh covered selection = %+v, admitted=%t", rows, ok)
	}
	if _, ok := cache.FreshRectangle(operation.ID, source, retained, lineRegion(0, 4)); ok {
		t.Fatal("partially covered rectangle was accepted")
	}
	wrongSource := source
	wrongSource.Revision++
	if _, ok := cache.FreshRectangle(operation.ID, wrongSource, retained, want); ok {
		t.Fatal("older topology was accepted even with a colliding region key")
	}
	wrongSource = source
	wrongSource.Peer.Incarnation = "replacement"
	if _, ok := cache.FreshRectangle(operation.ID, wrongSource, retained, want); ok {
		t.Fatal("old supplier incarnation was accepted")
	}
	now = now.Add(time.Second)
	if _, ok := cache.FreshRectangle(operation.ID, source, retained, want); ok {
		t.Fatal("freshness cap did not reject the old supplier frame")
	}
	cache.Close()
	assertHeld(t, cache, 0, 0)
}
