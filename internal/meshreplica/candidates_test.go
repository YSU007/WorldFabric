package meshreplica

import (
	"errors"
	"math"
	"reflect"
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/protocol/mesh"
)

func TestIndexedFeedMatchesScanAcrossPublications(t *testing.T) {
	scan, indexed := candidateFeedPair(t, 2, 8)
	mask, err := interest.NewChunkCoverage(foundation.GridCoord{}, foundation.GridCoord{X: 4}, 8)
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range []int64{0, 4} {
		coord := foundation.GridCoord{X: x}
		if err := mask.Set(coord, coord); err != nil {
			t.Fatal(err)
		}
	}
	envelope := candidateBounds(-8, -2, 40, 2)
	rectangles := mesh.ReplicaRequest{
		Bounds: envelope, GlobalKind: "troop",
		Regions: []foundation.Bounds{
			candidateBounds(0, -2, 7, 2), candidateBounds(3, -2, 10, 2), candidateBounds(32, -2, 34, 2),
		},
	}
	coverage := mesh.ReplicaRequest{Bounds: envelope, ChunkCoverage: mask, GlobalKind: "troop"}

	// Keep enough unrelated rows for the small candidate boxes to use the
	// grid. All these rows are outside the viewport and kind selection.
	filler := make([]ghost.Replica, 32)
	for i := range filler {
		filler[i] = candidateReplica(foundation.EntityID(100+i), 1, float64(200+i*8), 40, "npc")
	}
	original := []ghost.Replica{
		candidateReplica(5, 1, 8, 0, "npc"),
		candidateReplica(4, 1, 80, 0, "troop"),
		candidateReplica(3, 4, 33, 0, "npc"),
		candidateReplica(2, 1, 20, 0, "npc"),
		candidateReplica(1, 1, 4, 0, "npc"),
	}
	initial := append(slices.Clone(original), filler...)
	for _, feed := range []*Feed{scan, indexed} {
		publish(t, feed, initial...)
	}
	initial[0].View.Components["public"][0] = 25
	startViews := checkCandidateParity(t, scan, indexed, rectangles, true)
	checkCandidateIDs(t, startViews, 1, 3, 4, 5)
	if startViews[len(startViews)-1].View.Components["public"][0] != 7 {
		t.Fatal("Publish retained the caller's component bytes")
	}
	checkCandidateIDs(t, checkCandidateParity(t, scan, indexed, coverage, true), 1, 3, 4)

	added := candidateReplica(6, 1, 90, 0, "troop")
	for _, feed := range []*Feed{scan, indexed} {
		if err := feed.Add(added); err != nil {
			t.Fatal(err)
		}
	}
	added.View.Components["public"][0] = 26
	checkCandidateIDs(t, checkCandidateParity(t, scan, indexed, coverage, true), 1, 3, 4, 6)
	afterPublish := rectangles
	afterPublish.Generation, afterPublish.After = "candidate", 1
	addDelta := checkCandidateFrame(t, scan, indexed, afterPublish)
	if addDelta.Reset || addDelta.Base != 1 || addDelta.Sequence != 2 ||
		!slices.Equal(changeIDs(addDelta), []foundation.EntityID{6}) ||
		addDelta.Changes[0].Replica == nil || addDelta.Changes[0].Replica.View.Components["public"][0] != 7 {
		t.Fatalf("Add failed to retain an independent delta: %+v", addDelta)
	}

	moved := candidateReplica(1, 2, 12, 0, "npc")
	joinedKind := candidateReplica(2, 2, 20, 0, "troop")
	transferred := candidateReplica(3, 1, 35, 0, "npc")
	transferred.Epoch, transferred.Owner = 2, "west"
	leftKind := candidateReplica(4, 2, 80, 0, "npc")
	inserted := candidateReplica(7, 1, 5, 0, "npc")
	candidatePatch(t, scan, indexed, []mesh.ReplicaChange{
		{ID: 1, Replica: &moved}, {ID: 2, Replica: &joinedKind}, {ID: 3, Replica: &transferred},
		{ID: 4, Replica: &leftKind}, {ID: 5}, {ID: 7, Replica: &inserted},
	})
	inserted.View.Components["public"][0] = 27
	checkCandidateIDs(t, checkCandidateParity(t, scan, indexed, rectangles, true), 2, 6, 7)
	chunkViews := checkCandidateParity(t, scan, indexed, coverage, true)
	checkCandidateIDs(t, chunkViews, 2, 3, 6, 7)
	if chunkViews[1].Epoch != 2 || chunkViews[1].Owner != "west" || chunkViews[1].View.Version != 1 {
		t.Fatalf("coverage returned the wrong authority after epoch change: %+v", chunkViews[1])
	}

	changeSubset := rectangles
	changeSubset.Generation, changeSubset.After = "candidate", 2
	del := checkCandidateFrame(t, scan, indexed, changeSubset)
	if del.Reset || del.Base != 2 || del.Sequence != 3 ||
		!slices.Equal(changeIDs(del), []foundation.EntityID{1, 2, 3, 4, 5, 7}) {
		t.Fatalf("unexpected regional delta: %+v", del)
	}
	for _, c := range del.Changes {
		addOrUpdate := c.ID == 2 || c.ID == 7
		if (c.Replica != nil) != addOrUpdate {
			t.Fatalf("incorrect delta membership for %d: %+v", c.ID, c)
		}
	}

	// Rejecting the late row must leave the earlier movement, index and
	// cursor untouched. Mutating a selection must leave the other readers'
	// owned copies and retained publication payload unchanged.
	wouldMove := candidateReplica(1, 3, 2, 0, "npc")
	stale := candidateReplica(2, 1, 1, 0, "npc")
	for _, feed := range []*Feed{scan, indexed} {
		if err := feed.ApplyChanges([]mesh.ReplicaChange{{ID: 1, Replica: &wouldMove}, {ID: 2, Replica: &stale}}); !errors.Is(err, ErrInvalidFeed) {
			t.Fatalf("atomic patch accepted a stale tail: %v", err)
		}
	}
	chunkViews[0].View.Components["public"][0] = 28
	delete(chunkViews[len(chunkViews)-1].View.Components, "public")
	selection := checkCandidateParity(t, scan, indexed, coverage, true)
	for _, replica := range selection {
		if !slices.Equal(replica.View.Components["public"], []byte{7}) {
			t.Fatalf("write or read aliased retained payloads: %+v", replica)
		}
	}
	if then := checkCandidateFrame(t, scan, indexed, changeSubset); !reflect.DeepEqual(del, then) {
		t.Fatalf("rejected patch changed the history: %+v", then)
	}

	transferred.View.Version++
	transferred.View.Position.X = 32
	next := append([]ghost.Replica{transferred, moved}, filler...)
	for _, feed := range []*Feed{scan, indexed} {
		publish(t, feed, next...)
	}
	for _, request := range []mesh.ReplicaRequest{rectangles, coverage} {
		checkCandidateIDs(t, checkCandidateParity(t, scan, indexed, request, true), 3)
		for _, cursor := range []struct {
			generation string
			after      uint64
		}{{"candidate", 1}, {"candidate", 5}, {"old-boot", 4}} {
			request.Generation, request.After = cursor.generation, cursor.after
			reset := checkCandidateFrame(t, scan, indexed, request)
			if !reset.Reset || reset.Sequence != 4 || !slices.Equal(changeIDs(reset), []foundation.EntityID{3}) {
				t.Fatalf("bad reset for cursor %+v: %+v", cursor, reset)
			}
			reset.Changes[0].Replica.View.Components["public"][0] = 29
		}
		if current := checkCandidateParity(t, scan, indexed, request, true); current[0].View.Components["public"][0] != 7 {
			t.Fatal("reset payload aliased a later selection")
		}
	}
}

func TestIndexedFeedPreservesSelectionOnCoordinateOverflow(t *testing.T) {
	scan, indexed := candidateFeedPair(t, 2, 8)
	one := candidateReplica(1, 1, 2, 0, "npc")
	two := candidateReplica(2, 1, 80, 0, "troop")
	magnitude := math.MaxFloat64
	broad := mesh.ReplicaRequest{Bounds: candidateBounds(-magnitude, 0, magnitude, 0)}
	near := mesh.ReplicaRequest{Bounds: candidateBounds(0, 0, 4, 0), GlobalKind: "troop"}
	for _, feed := range []*Feed{scan, indexed} {
		publish(t, feed, one, two)
	}
	// Query endpoints may overflow the index even while all entities fit.
	checkCandidateIDs(t, checkCandidateParity(t, scan, indexed, broad, false), 1, 2)
	checkCandidateIDs(t, checkCandidateParity(t, scan, indexed, near, true), 1, 2)

	one.View.Version++
	one.View.Position.X = magnitude
	candidatePatch(t, scan, indexed, []mesh.ReplicaChange{{ID: 1, Replica: &one}})
	far := mesh.ReplicaRequest{Bounds: candidateBounds(magnitude, 0, magnitude, 0)}
	checkCandidateIDs(t, checkCandidateParity(t, scan, indexed, far, false), 1)
	checkCandidateIDs(t, checkCandidateParity(t, scan, indexed, near, false), 2)
	near.Generation, near.After = "candidate", 1
	delta := checkCandidateFrame(t, scan, indexed, near)
	if delta.Reset || !slices.Equal(changeIDs(delta), []foundation.EntityID{1}) || delta.Changes[0].Replica != nil {
		t.Fatalf("overflow movement lost the departure delta: %+v", delta)
	}
	three := candidateReplica(3, 1, -magnitude, 0, "troop")
	for _, feed := range []*Feed{scan, indexed} {
		if err := feed.Add(three); err != nil {
			t.Fatal(err)
		}
		bad := candidateReplica(4, 1, math.NaN(), 0, "npc")
		if err := feed.Add(bad); !errors.Is(err, ErrInvalidFeed) {
			t.Fatalf("accepted a nonfinite replica: %v", err)
		}
		badRequest := mesh.ReplicaRequest{Bounds: candidateBounds(math.Inf(-1), 0, 0, 0)}
		if rows, ok, err := feed.IndexedSelection(badRequest); !errors.Is(err, ErrInvalidRequest) || ok || rows != nil {
			t.Fatalf("accepted nonfinite selection: %+v %t %v", rows, ok, err)
		}
	}
	checkCandidateIDs(t, checkCandidateParity(t, scan, indexed, near, false), 2, 3)
	one.View.Version++
	one.View.Position.X = 4
	candidatePatch(t, scan, indexed, []mesh.ReplicaChange{{ID: 1, Replica: &one}, {ID: 3}})
	checkCandidateIDs(t, checkCandidateParity(t, scan, indexed, near, false), 1, 2)
	checkCandidateIDs(t, checkCandidateParity(t, scan, indexed, far, false))
}

func TestIndexedFeedUsesSparseCoverageBeyondEnvelopeBudget(t *testing.T) {
	scan, indexed := candidateFeedPair(t, 2, 8)
	far := foundation.GridCoord{X: 511, Y: 511}
	coverage, err := interest.NewChunkCoverage(foundation.GridCoord{}, far, 8)
	if err != nil {
		t.Fatal(err)
	}
	for _, coord := range []foundation.GridCoord{{}, far} {
		if err := coverage.Set(coord, coord); err != nil {
			t.Fatal(err)
		}
	}
	replicas := []ghost.Replica{
		candidateReplica(1, 1, 2, 1, "resource"),
		candidateReplica(2, 1, 2048, 2048, "resource"),
		candidateReplica(3, 1, 4095, 4095, "resource"),
		candidateReplica(4, 1, -32, 0, "troop"),
	}
	for _, feed := range []*Feed{scan, indexed} {
		publish(t, feed, replicas...)
	}
	envelope := mesh.ReplicaRequest{Bounds: candidateBounds(0, 0, 4095, 4095), GlobalKind: "troop"}
	checkCandidateIDs(t, checkCandidateParity(t, scan, indexed, envelope, false), 1, 2, 3, 4)
	envelope.ChunkCoverage = coverage
	checkCandidateIDs(t, checkCandidateParity(t, scan, indexed, envelope, true), 1, 3, 4)
}

func candidateBounds(minX, minY, maxX, maxY float64) foundation.Bounds {
	return foundation.Bounds{Min: foundation.Vec2{X: minX, Y: minY}, Max: foundation.Vec2{X: maxX, Y: maxY}}
}

func candidateReplica(id foundation.EntityID, version foundation.Version, x, y float64, kind string) ghost.Replica {
	replica := testReplica(id, version, x)
	replica.View.Position.Y = y
	replica.View.Kind = kind
	replica.View.Components = map[string][]byte{"public": {7}}
	return replica
}

func candidateFeedPair(t testing.TB, history int, gridSize float64) (*Feed, *Feed) {
	t.Helper()
	indexed, err := NewIndexedFeed("candidate", history, gridSize)
	if err != nil {
		t.Fatal(err)
	}
	return NewFeed("candidate", history), indexed
}

func candidatePatch(t testing.TB, scan, indexed *Feed, patch []mesh.ReplicaChange) {
	t.Helper()
	for _, feed := range []*Feed{scan, indexed} {
		if err := feed.ApplyChanges(patch); err != nil {
			t.Fatal(err)
		}
	}
}

func checkCandidateFrame(t testing.TB, scan, indexed *Feed, request mesh.ReplicaRequest) mesh.ReplicaFrame {
	t.Helper()
	want, scanErr := scan.Frame(request)
	got, indexErr := indexed.Frame(request)
	if scanErr != nil || indexErr != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("indexed frame differs from the scan: changes=%d/%d, scan=%v index=%v", len(got.Changes), len(want.Changes), scanErr, indexErr)
	}
	return got
}

func checkCandidateParity(t testing.TB, scan, indexed *Feed, request mesh.ReplicaRequest, expectIndexed bool) []ghost.Replica {
	t.Helper()
	fallback, handled, err := scan.IndexedSelection(request)
	if err != nil || handled || fallback != nil {
		t.Fatalf("plain Feed reported indexed rows: %d, handled=%t, error=%v", len(fallback), handled, err)
	}
	got, ok, err := indexed.IndexedSelection(request)
	if err != nil || ok != expectIndexed || (!ok && got != nil) {
		t.Fatalf("indexed selection: rows=%d handled=%t want handled=%t error=%v", len(got), ok, expectIndexed, err)
	}
	request.Generation, request.After = "", 0
	reset := checkCandidateFrame(t, scan, indexed, request)
	if !reset.Reset || (ok && len(reset.Changes) != len(got)) {
		t.Fatalf("selection differs from reset frame: rows=%d reset=%t frame rows=%d", len(got), reset.Reset, len(reset.Changes))
	}
	if !ok {
		// Frame still guarantees complete selection when the grid cannot
		// serve the request. Validate its rows independently below.
		for _, change := range reset.Changes {
			if change.Replica == nil || change.Replica.View.ID != change.ID {
				t.Fatalf("incomplete reset fallback: %+v", change)
			}
			got = append(got, *change.Replica)
		}
		return got
	}
	for i, replica := range got {
		change := reset.Changes[i]
		if change.ID != replica.View.ID || change.Replica == nil || !reflect.DeepEqual(*change.Replica, replica) {
			t.Fatalf("selection row %d differs from reset: %+v vs %+v", i, replica, change)
		}
	}
	return got
}

func checkCandidateIDs(t *testing.T, views []ghost.Replica, want ...foundation.EntityID) {
	t.Helper()
	got := make([]foundation.EntityID, 0, len(views))
	for _, view := range views {
		got = append(got, view.View.ID)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("selection IDs = %v, want %v", got, want)
	}
}
