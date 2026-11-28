package meshreplica

import (
	"errors"
	"math"
	"reflect"
	"testing"

	"distributed_world_engine/protocol/mesh"
)

func TestFeedUpdateMatchesFullPublication(t *testing.T) {
	feed, control := NewFeed("boot", 2), NewFeed("boot", 2)
	old, unrelated := testReplica(1, 3, 9), testReplica(2, 1, 8)
	old.View.Kind = "marker"
	old.View.Components = map[string][]byte{"route": {'x'}}
	for _, candidate := range []*Feed{feed, control} {
		publish(t, candidate, old, unrelated)
	}
	request := mesh.ReplicaRequest{Bounds: lineRegion(1, 4), GlobalKind: "marker", Generation: "boot", After: 1}
	otherRequest := mesh.ReplicaRequest{Bounds: lineRegion(0, 20)}
	next := old.Clone()
	next.View.Position.X, next.View.Kind, next.View.Version = 10, "troop", 4
	next.View.Components["route"][0] = 'y'
	if matched, err := feed.Update(old, next); !matched || err != nil {
		t.Fatalf("known replacement = %t, %v", matched, err)
	}
	publish(t, control, next, unrelated)
	// The old marker was only selected by kind, outside the spatial bounds.
	// Replacing its kind must produce the same tombstone as full Publish.
	frame := readFrame(t, feed, request)
	if len(frame.Changes) != 1 || frame.Changes[0].ID != old.View.ID || frame.Changes[0].Replica != nil ||
		!reflect.DeepEqual(frame, readFrame(t, control, request)) {
		t.Fatalf("single Update changed the filtered delta: %+v", frame)
	}
	next.View.Components["route"][0] = 'z'
	if snapshot := readFrame(t, feed, otherRequest); !reflect.DeepEqual(snapshot, readFrame(t, control, otherRequest)) {
		t.Fatalf("single Update touched another row or aliased its input: %+v", snapshot)
	}
	current := next.Clone()
	current.View.Components["route"][0] = 'y'
	if matched, err := feed.Update(current, current); !matched || err != nil {
		t.Fatalf("identical replacement = %t, %v", matched, err)
	}
	later := current
	later.Epoch++
	later.View.Version = 1
	if matched, err := feed.Update(old, later); matched || err != nil {
		t.Fatalf("baseline mismatch = %t, %v", matched, err)
	}
	if matched, err := feed.Update(current, old); matched || !errors.Is(err, ErrInvalidFeed) {
		t.Fatalf("stale replacement = %t, %v", matched, err)
	}
	if matched, err := feed.Update(current, next); matched || !errors.Is(err, ErrInvalidFeed) {
		t.Fatalf("equivocation = %t, %v", matched, err)
	}
	if snapshot := readFrame(t, feed, otherRequest); !reflect.DeepEqual(snapshot, readFrame(t, control, otherRequest)) {
		t.Fatalf("rejected updates changed the Feed: %+v", snapshot)
	}
	if matched, err := feed.Update(current, later); !matched || err != nil {
		t.Fatalf("higher epoch with reset view version = %t, %v", matched, err)
	}
	publish(t, control, later, unrelated)
	if snapshot := readFrame(t, feed, otherRequest); !reflect.DeepEqual(snapshot, readFrame(t, control, otherRequest)) {
		t.Fatalf("new epoch diverged from full Publish: %+v", snapshot)
	}
	request.After = 0
	if reset := readFrame(t, feed, request); !reset.Reset || !reflect.DeepEqual(reset, readFrame(t, control, request)) {
		t.Fatalf("Update changed retained history boundaries: %+v", reset)
	}
}

func TestFeedUpdateRejectsSequenceExhaustionWithoutChange(t *testing.T) {
	feed := NewFeed("boot", 2)
	old := testReplica(1, 1, 1)
	publish(t, feed, old)
	feed.sequence = math.MaxUint64
	before := readFrame(t, feed, mesh.ReplicaRequest{Bounds: lineRegion(0, 10)})
	next := old
	next.View.Version++
	if matched, err := feed.Update(old, next); matched || !errors.Is(err, ErrInvalidFeed) {
		t.Fatalf("exhausted Feed Update = %t, %v", matched, err)
	}
	if matched, err := feed.Update(old, old); !matched || err != nil {
		t.Fatalf("unchanged Feed Update at exhausted sequence = %t, %v", matched, err)
	}
	if after := readFrame(t, feed, mesh.ReplicaRequest{Bounds: lineRegion(0, 10)}); !reflect.DeepEqual(before, after) || feed.count != 1 {
		t.Fatalf("sequence exhaustion changed Feed: %+v", after)
	}
}
