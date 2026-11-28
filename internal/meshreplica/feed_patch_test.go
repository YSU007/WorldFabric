package meshreplica

import (
	"errors"
	"reflect"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/protocol/mesh"
)

func TestFeedPatchMatchesFullSnapshotsAndRegionalHistory(t *testing.T) {
	baseline, patched := NewFeed("boot", 2), NewFeed("boot", 2)
	one := testReplica(1, 1, 1)
	two := testReplica(2, 1, 12)
	two.View.Kind = "scout"
	initial := []ghost.Replica{one, two, testReplica(3, 1, 3)}
	publish(t, baseline, initial...)
	publish(t, patched, initial...)
	one = testReplica(1, 2, 15)
	four := testReplica(4, 1, 4)
	four.View.Components = map[string][]byte{"color": {3}}
	changes := []mesh.ReplicaChange{
		{ID: 1, Replica: &one}, {ID: 2}, {ID: 4, Replica: &four},
	}
	if err := patched.ApplyChanges(changes); err != nil {
		t.Fatal(err)
	}
	publish(t, baseline, one, initial[2], four)
	four.View.Components["color"][0] = 9
	request := mesh.ReplicaRequest{Bounds: lineRegion(0, 8), GlobalKind: "scout", Generation: "boot", After: 1}
	delta := readFrame(t, patched, request)
	if len(delta.Changes) != 3 || delta.Changes[0].Replica != nil || delta.Changes[1].Replica != nil ||
		delta.Changes[2].Replica.View.Components["color"][0] != 3 {
		t.Fatalf("patch lost a tombstone or aliased the inserted view: %+v", delta)
	}
	checkFrames := func() {
		t.Helper()
		for _, kind := range []string{"", "scout"} {
			for _, after := range []uint64{0, 1, 2, 3, 4} {
				want := mesh.ReplicaRequest{Bounds: lineRegion(0, 8), GlobalKind: kind, Generation: "boot", After: after}
				if left, right := readFrame(t, baseline, want), readFrame(t, patched, want); !reflect.DeepEqual(left, right) {
					t.Fatalf("different frames after %d, kind %q: %+v versus %+v", after, kind, left, right)
				}
			}
		}
	}
	checkFrames()

	// A late invalid row must reject earlier valid writes from the same patch.
	one = testReplica(1, 3, 2)
	stale := testReplica(3, 0, 4)
	for _, bad := range [][]mesh.ReplicaChange{
		{{ID: 1, Replica: &one}, {ID: 3, Replica: &stale}},
		{{ID: 1, Replica: &one}, {ID: 1}},
		{{ID: 1, Replica: &one}, {ID: 7, Replica: &one}},
	} {
		if err := patched.ApplyChanges(bad); !errors.Is(err, ErrInvalidFeed) {
			t.Fatalf("patch should be rejected: %v", err)
		}
		checkFrames()
	}

	// A no-op patch preserves the sequence, then full snapshots can be
	// interleaved with patch publications and the old history still expires.
	current := initial[2]
	if err := patched.ApplyChanges([]mesh.ReplicaChange{{ID: current.View.ID, Replica: &current}, {ID: 8}}); err != nil {
		t.Fatal(err)
	}
	checkFrames()
	for version := foundation.Version(2); version <= 3; version++ {
		current.View.Version = version
		publish(t, baseline, current)
		if version == 2 {
			if err := patched.ApplyChanges([]mesh.ReplicaChange{{ID: 1}, {ID: 3, Replica: &current}, {ID: 4}}); err != nil {
				t.Fatal(err)
			}
		} else {
			publish(t, patched, current)
		}
		checkFrames()
	}
}
