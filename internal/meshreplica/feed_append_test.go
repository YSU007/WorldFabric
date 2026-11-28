package meshreplica

import (
	"errors"
	"math"
	"reflect"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/protocol/mesh"
)

func TestFeedAddMaintainsSnapshotAndHistory(t *testing.T) {
	feed := NewFeed("boot", 2)
	request := mesh.ReplicaRequest{Bounds: lineRegion(-1, 10)}
	old := testReplica(3, 1, 3)
	publish(t, feed, old)
	begin := readFrame(t, feed, request)
	added := testReplica(4, 1, 4)
	added.View.Kind = "global"
	added.View.Components = map[string][]byte{"public": {7}}
	if err := feed.Add(added); err != nil {
		t.Fatal(err)
	}
	added.View.Components["public"][0]++
	request.Generation, request.After = begin.Generation, begin.Sequence
	change := readFrame(t, feed, request)
	if change.Reset || change.Base != begin.Sequence || change.Sequence != begin.Sequence+1 ||
		len(change.Changes) != 1 || change.Changes[0].ID != added.View.ID ||
		change.Changes[0].Replica == nil || len(change.Changes[0].Replica.View.Components["public"]) != 1 ||
		change.Changes[0].Replica.View.Components["public"][0] != 7 {
		t.Fatalf("bad Add delta: %+v", change)
	}

	request = mesh.ReplicaRequest{Bounds: request.Bounds}
	before := readFrame(t, feed, request)
	invalid := testReplica(5, 0, 5)
	for _, view := range []ghost.Replica{old, added, invalid} {
		if err := feed.Add(view); !errors.Is(err, ErrInvalidFeed) {
			t.Fatalf("invalid Add returned %v", err)
		}
	}
	if after := readFrame(t, feed, request); !reflect.DeepEqual(before, after) {
		t.Fatalf("a rejected Add changed the feed: %+v", after)
	}

	// Mix Add with complete publications. An omitted row still produces a
	// kind-filtered tombstone and the newest generation cursor stays valid.
	old.View.Version++
	publish(t, feed, old)
	request.Generation, request.After = change.Generation, change.Sequence
	request.Bounds, request.GlobalKind = lineRegion(2, 3.5), added.View.Kind
	delta := readFrame(t, feed, request)
	if delta.Reset || delta.Sequence != change.Sequence+1 ||
		!reflect.DeepEqual(changeIDs(delta), []foundation.EntityID{3, 4}) || delta.Changes[1].Replica != nil {
		t.Fatalf("Add/Publish changed filtered history: %+v", delta)
	}
	request.After = 0
	reset := readFrame(t, feed, request)
	if !reset.Reset || len(reset.Changes) != 1 || reset.Changes[0].ID != old.View.ID {
		t.Fatalf("lost history did not reset: %+v", reset)
	}
}

func TestFeedAddAndPublishRejectSequenceExhaustion(t *testing.T) {
	feed := NewFeed("boot", 2)
	first := testReplica(1, 1, 1)
	publish(t, feed, first)
	feed.sequence = math.MaxUint64
	request := mesh.ReplicaRequest{Bounds: lineRegion(-1, 10)}
	before := readFrame(t, feed, request)
	history := append([]publication(nil), feed.history...)
	start, count := feed.start, feed.count
	second := testReplica(2, 1, 2)
	if err := feed.Add(second); !errors.Is(err, ErrInvalidFeed) {
		t.Fatalf("Add at exhausted sequence returned %v", err)
	}
	if err := feed.Publish([]ghost.Replica{first, second}); !errors.Is(err, ErrInvalidFeed) {
		t.Fatalf("Publish at exhausted sequence returned %v", err)
	}
	if current := readFrame(t, feed, request); !reflect.DeepEqual(current, before) ||
		feed.start != start || feed.count != count || !reflect.DeepEqual(feed.history, history) {
		t.Fatalf("exhausted Feed changed its views or history: %+v", current)
	}
}
