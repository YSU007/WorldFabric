package meshreplica

import (
	"errors"
	"reflect"
	"slices"
	"sync"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/protocol/mesh"
)

func TestFeedPublishesRegionNetChanges(t *testing.T) {
	feed := NewFeed("boot-a", 4)
	region := lineRegion(0, 4)
	initial := []ghost.Replica{testReplica(1, 1, 2), testReplica(2, 1, 6)}
	publish(t, feed, initial...)
	baseline := readFrame(t, feed, mesh.ReplicaRequest{Bounds: region})
	if !baseline.Reset || baseline.Base != 0 || baseline.Sequence != 1 ||
		!slices.Equal(changeIDs(baseline), []foundation.EntityID{1}) {
		t.Fatalf("initial baseline = %+v", baseline)
	}

	publish(t, feed, testReplica(1, 2, 5), testReplica(2, 2, 2), testReplica(3, 1, 3))
	publish(t, feed, testReplica(1, 2, 5), testReplica(2, 3, 4))
	delta := readFrame(t, feed, mesh.ReplicaRequest{Bounds: region, Generation: baseline.Generation, After: baseline.Sequence})
	if delta.Reset || delta.Base != 1 || delta.Sequence != 3 ||
		!slices.Equal(changeIDs(delta), []foundation.EntityID{1, 2}) {
		t.Fatalf("coalesced delta = %+v", delta)
	}
	if delta.Changes[0].Replica != nil || delta.Changes[1].Replica == nil ||
		delta.Changes[1].Replica.View.Position.X != 4 || delta.Changes[1].Replica.View.Version != 3 {
		t.Fatalf("wrong net membership or version in %+v", delta.Changes)
	}

	outside := readFrame(t, feed, mesh.ReplicaRequest{Bounds: lineRegion(10, 20), Generation: "boot-a", After: 1})
	if outside.Reset || outside.Base != 1 || outside.Sequence != 3 || len(outside.Changes) != 0 {
		t.Fatalf("region with no intersecting entity changes = %+v", outside)
	}
}

func TestFeedResetsMissingHistoryAndGeneration(t *testing.T) {
	feed := NewFeed("boot-a", 2)
	for version := foundation.Version(1); version <= 5; version++ {
		publish(t, feed, testReplica(1, version, float64(version)))
	}
	region := lineRegion(-1, 10)
	for _, after := range []uint64{0, 2, 6} {
		frame := readFrame(t, feed, mesh.ReplicaRequest{Bounds: region, Generation: "boot-a", After: after})
		if !frame.Reset || frame.Base != 0 || frame.Sequence != 5 || len(frame.Changes) != 1 ||
			frame.Changes[0].Replica.View.Version != 5 {
			t.Fatalf("lost/invalid history %d: %+v", after, frame)
		}
	}
	frame := readFrame(t, feed, mesh.ReplicaRequest{Bounds: region, Generation: "boot-a", After: 3})
	if frame.Reset || frame.Base != 3 || frame.Sequence != 5 || len(frame.Changes) != 1 {
		t.Fatalf("earliest retained cursor = %+v", frame)
	}
	staleGeneration := readFrame(t, feed, mesh.ReplicaRequest{Bounds: region, Generation: "boot-previous", After: 5})
	if !staleGeneration.Reset || staleGeneration.Generation != "boot-a" {
		t.Fatalf("stale generation = %+v", staleGeneration)
	}

	snapshotOnly := NewFeed("snapshot", 0)
	publish(t, snapshotOnly, testReplica(1, 1, 0))
	current := readFrame(t, snapshotOnly, mesh.ReplicaRequest{Bounds: region, Generation: "snapshot", After: 1})
	if current.Reset || current.Base != 1 || len(current.Changes) != 0 {
		t.Fatalf("same cursor without a history = %+v", current)
	}
	lagged := readFrame(t, snapshotOnly, mesh.ReplicaRequest{Bounds: region, Generation: "snapshot"})
	if !lagged.Reset || len(lagged.Changes) != 1 {
		t.Fatalf("lagged cursor without a history = %+v", lagged)
	}
}

func TestFeedRejectsEquivocationAndOwnsSnapshots(t *testing.T) {
	feed := NewFeed("boot-a", 2)
	replica := testReplica(1, 2, 2)
	replica.View.Components = map[string][]byte{"kind": {7}}
	publish(t, feed, replica)
	replica.View.Components["kind"][0] = 8
	if err := feed.Publish([]ghost.Replica{replica}); !errors.Is(err, ErrInvalidFeed) {
		t.Fatalf("equal version with changed payload: %v", err)
	}
	if err := feed.Publish([]ghost.Replica{testReplica(1, 1, 2)}); !errors.Is(err, ErrInvalidFeed) {
		t.Fatalf("stale publication: %v", err)
	}
	if err := feed.Publish([]ghost.Replica{testReplica(2, 1, 0), testReplica(2, 1, 1)}); !errors.Is(err, ErrInvalidFeed) {
		t.Fatalf("duplicate entity in publication: %v", err)
	}
	frame := readFrame(t, feed, mesh.ReplicaRequest{Bounds: lineRegion(-1, 3)})
	if frame.Sequence != 1 || len(frame.Changes) != 1 || frame.Changes[0].Replica.View.Components["kind"][0] != 7 {
		t.Fatalf("rejected or aliased publication changed the feed: %+v", frame)
	}
	frame.Changes[0].Replica.View.Components["kind"][0] = 9
	frame = readFrame(t, feed, mesh.ReplicaRequest{Bounds: lineRegion(-1, 3)})
	if frame.Changes[0].Replica.View.Components["kind"][0] != 7 {
		t.Fatal("frame exposed retained component bytes")
	}
}

func TestFeedConcurrentReadersSeeCompletePublications(t *testing.T) {
	feed := NewFeed("a", 3)
	reg := lineRegion(0, 100)
	start := make(chan struct{})
	var readers sync.WaitGroup
	for range 3 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			<-start
			for range 48 {
				frame, err := feed.Frame(mesh.ReplicaRequest{Bounds: reg})
				if err != nil || !frame.Reset || frame.Base != 0 {
					t.Errorf("concurrent reset: %+v, %v", frame, err)
					return
				}
				if frame.Sequence == 0 && len(frame.Changes) == 0 {
					continue
				}
				if len(frame.Changes) != 2 {
					t.Errorf("partial publication: %+v", frame)
					return
				}
				for _, change := range frame.Changes {
					if change.Replica.View.Version != foundation.Version(frame.Sequence) {
						t.Errorf("inconsistent sequence and frame versions: %+v", frame)
						return
					}
				}
			}
		}()
	}
	close(start)
	for version := foundation.Version(1); version <= 48; version++ {
		first, second := testReplica(1, version, float64(version)), testReplica(2, version, float64(version))
		if version%2 == 1 {
			publish(t, feed, first, second)
		} else if err := feed.PublishChanges([]mesh.ReplicaChange{
			{ID: first.View.ID, Replica: &first}, {ID: second.View.ID, Replica: &second},
		}); err != nil {
			t.Error(err)
			break
		}
	}
	readers.Wait()
}

func testReplica(id foundation.EntityID, version foundation.Version, x float64) ghost.Replica {
	return ghost.Replica{Owner: "east", Epoch: 1, View: entity.View{
		ID: id, Kind: "npc", Position: foundation.Vec2{X: x}, Version: version,
	}}
}

func lineRegion(start, end float64) foundation.Bounds {
	return foundation.Bounds{Min: foundation.Vec2{X: start}, Max: foundation.Vec2{X: end}}
}

func publish(t *testing.T, feed *Feed, replicas ...ghost.Replica) {
	t.Helper()
	if err := feed.Publish(replicas); err != nil {
		t.Fatal(err)
	}
}

func readFrame(t *testing.T, feed *Feed, request mesh.ReplicaRequest) mesh.ReplicaFrame {
	t.Helper()
	frame, err := feed.Frame(request)
	if err != nil {
		t.Fatal(err)
	}
	return frame
}

func changeIDs(frame mesh.ReplicaFrame) []foundation.EntityID {
	ids := make([]foundation.EntityID, 0, len(frame.Changes))
	for _, change := range frame.Changes {
		ids = append(ids, change.ID)
	}
	return ids
}

func TestFeedPatchMatchesFullPublicationAndRejectsPartialChange(t *testing.T) {
	full, patch := NewFeed("same", 4), NewFeed("same", 4)
	initial := []ghost.Replica{testReplica(1, 1, 2), testReplica(2, 1, 3), testReplica(3, 1, 6)}
	publish(t, full, initial...)
	publish(t, patch, initial...)
	moved := testReplica(1, 2, 5)
	added := testReplica(4, 1, 3)
	added.View.Components = map[string][]byte{"skin": {7}}
	publish(t, full, moved, initial[2], added)
	err := patch.PublishChanges([]mesh.ReplicaChange{{ID: 1, Replica: &moved}, {ID: 2}, {ID: 4, Replica: &added}})
	if err != nil {
		t.Fatal(err)
	}
	added.View.Components["skin"][0] = 8

	first := testReplica(1, 3, 6)
	stale := testReplica(4, 1, 9)
	if err := patch.PublishChanges([]mesh.ReplicaChange{{ID: 1, Replica: &first}, {ID: 4, Replica: &stale}}); !errors.Is(err, ErrInvalidFeed) {
		t.Fatalf("stale patch returned %v", err)
	}
	if err := patch.PublishChanges([]mesh.ReplicaChange{{ID: 2}, {ID: 1}}); !errors.Is(err, ErrInvalidFeed) {
		t.Fatalf("unordered patch returned %v", err)
	}
	if err := patch.PublishChanges([]mesh.ReplicaChange{{ID: 1, Replica: &moved}, {ID: 2}}); err != nil {
		t.Fatalf("unchanged patch returned %v", err)
	}
	for _, bounds := range []foundation.Bounds{lineRegion(0, 4), lineRegion(4, 8), lineRegion(0, 10)} {
		for _, after := range []uint64{0, 1, 2} {
			request := mesh.ReplicaRequest{Bounds: bounds, Generation: "same", After: after}
			want, got := readFrame(t, full, request), readFrame(t, patch, request)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("patch differs from full publication: got %+v, want %+v", got, want)
			}
		}
	}
}
