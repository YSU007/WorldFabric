package world_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/world"
)

func TestTopologySplitBoundaryMoveAndMergePreserveLivePlacement(t *testing.T) {
	ctx := context.Background()
	cfg := config("map", "base")
	cfg.GhostMargin = 3
	w, err := world.New(world.Config{ID: "earth", Spaces: []world.SpaceConfig{cfg}})
	if err != nil {
		t.Fatal(err)
	}
	s, _ := w.Space("map")
	left := spawn(t, s, entity.Spec{
		Kind: "left", Position: foundation.Vec2{X: -1}, Velocity: foundation.Vec2{X: 1},
	})
	right := spawn(t, s, entity.Spec{
		Kind: "right", Position: foundation.Vec2{X: 1}, Components: map[string]entity.Component{
			"server-data": {Data: []byte{17}}, "visible": {Public: true, Data: []byte{12}},
		},
	})
	before, _ := s.Snapshot(right)
	deadline := foundation.SimTime(time.Second)
	timer, err := s.Schedule(ctx, deadline, entity.Command{
		Target: right, Kind: entity.SetComponent, Key: "arrived", Component: entity.Component{Public: true, Data: []byte{10}},
	})
	if err != nil {
		t.Fatal(err)
	}
	point := before.Position
	chunk, err := s.ChunkAt(point)
	if err != nil {
		t.Fatal(err)
	}
	if version, err := s.WriteChunk(ctx, chunk, 0, []byte("tiles")); err != nil || version != 1 {
		t.Fatalf("initial chunk load = %d, %v", version, err)
	}
	region, _ := interest.Circle(foundation.Vec2{}, 4)
	allow := func(entity.View) bool { return true }
	camera := s.NewObserver()
	base, err := s.NewCellObserver("base")
	if err != nil {
		t.Fatal(err)
	}
	assertFrameCount(t, camera, region, allow, 2)
	assertFrameCount(t, base, region, allow, 2)

	split := applyPlan(t, s, "split", 1, divided(0))
	if split.Version != 2 || split.ChangeID != "split" || split.Bounds != bounds || s.Cell() != "" {
		t.Fatalf("split = %+v, single cell = %s", split, s.Cell())
	}
	assertOwner(t, s, left, "base", 1)
	assertOwner(t, s, right, "east", 2)
	if ghost, found := s.Ghost("base", right); !found || ghost.Owner != "east" || ghost.Epoch != 2 ||
		len(ghost.View.Components) != 1 || ghost.View.Components["visible"][0] != 12 {
		t.Fatalf("split right ghost = %+v, found=%v", ghost, found)
	}
	assertFrameCount(t, camera, region, allow, 0)
	assertFrameCount(t, base, region, allow, 0)
	east, err := s.NewCellObserver("east")
	if err != nil {
		t.Fatal(err)
	}
	assertFrameCount(t, east, region, allow, 2)

	applyPlan(t, s, "move-boundary", split.Version, divided(2))
	assertOwner(t, s, right, "base", 3)
	if _, found := s.Ghost("base", right); found {
		t.Fatal("Real remains mirrored into its own cell")
	}
	if ghost, found := s.Ghost("east", right); !found || ghost.Epoch != 3 || ghost.Owner != "base" {
		t.Fatalf("moved-boundary ghost = %+v, found=%v", ghost, found)
	}
	assertFrameCount(t, east, region, allow, 0)

	merged := applyPlan(t, s, "merge", 3, []partition.Cell{{ID: "base", Bounds: bounds}})
	if merged.Version != 4 || len(merged.Cells) != 1 || s.Cell() != "base" {
		t.Fatalf("merge = %+v, single cell = %s", merged, s.Cell())
	}
	if _, err := s.QueryCell("east", region); !errors.Is(err, world.ErrCell) {
		t.Fatalf("removed cell still queryable: %v", err)
	}
	assertFrameCount(t, east, region, allow, 0)
	assertOwner(t, s, right, "base", 3)
	after, found := s.Snapshot(right)
	if !found || !reflect.DeepEqual(before, after) {
		t.Fatalf("topology mutated authoritative state: before=%+v after=%+v", before, after)
	}
	if id, err := s.ChunkAt(point); err != nil || id != chunk {
		t.Fatalf("chunk ID after topology changes = %+v, %v", id, err)
	}
	if data, found := s.ReadChunk(chunk); !found || data.Version != 1 || string(data.Data) != "tiles" {
		t.Fatalf("chunk data after topology changes = %+v, %v", data, found)
	}
	step, err := s.Step(ctx)
	if err != nil || len(step.Events) != 1 || step.Events[0].ID != timer || step.Events[0].Err != nil {
		t.Fatalf("preexisting event after topology changes = %+v, %v", step, err)
	}
	if mover, _ := s.Snapshot(left); mover.Position.X != 0 {
		t.Fatalf("preexisting movement did not advance: %+v", mover)
	}
	assertFrameCount(t, east, region, allow, 2)
}

func TestTopologyChangeIDIsReplayableAndGeometryNoop(t *testing.T) {
	ctx := context.Background()
	w, err := world.New(world.Config{ID: "earth", Spaces: []world.SpaceConfig{config("map", "base")}})
	if err != nil {
		t.Fatal(err)
	}
	s, _ := w.Space("map")
	original := divided(0)
	split := applyPlan(t, s, "split", 1, original)
	original[0].ID = "uncommitted"
	split.Cells[1].ID = "uncommitted"
	this, _ := s.Locate(foundation.Vec2{X: 1})
	if this != "east" {
		t.Fatalf("mutating a caller slice changed the committed layout: %s", this)
	}
	same := divided(0)
	same[0], same[1] = same[1], same[0]
	noop := applyPlan(t, s, "equivalent", 2, same)
	if noop.Version != 2 || noop.ChangeID != "split" {
		t.Fatalf("equivalent geometry changed version: %+v", noop)
	}
	applyPlan(t, s, "move-boundary", 2, divided(2))
	retry := applyPlan(t, s, "split", 1, divided(0))
	if retry.Version != 2 || !reflect.DeepEqual(retry.Cells, noop.Cells) {
		t.Fatalf("recorded result for historical retry = %+v", retry)
	}
	if got := s.Topology(); got.Version != 3 || got.ChangeID != "move-boundary" {
		t.Fatalf("historical retry changed active layout: %+v", got)
	}
	for _, plan := range []world.TopologyPlan{
		{ID: "old-unseen", ExpectedVersion: 2, Cells: divided(0)},
		{ID: "split", ExpectedVersion: 1, Cells: divided(-2)},
		{ID: "split", ExpectedVersion: 3, Cells: divided(0)},
	} {
		if _, err := s.ApplyTopology(ctx, plan); !errors.Is(err, world.ErrTopologyConflict) {
			t.Fatalf("conflicting plan %+v = %v", plan, err)
		}
	}
	invalid := []partition.Cell{{ID: "base", Bounds: bounds}, {ID: "extra", Bounds: bounds}}
	if _, err := s.ApplyTopology(ctx, world.TopologyPlan{ID: "invalid", ExpectedVersion: 3, Cells: invalid}); !errors.Is(err, world.ErrTopologyPlan) {
		t.Fatalf("overlapping layout accepted: %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.ApplyTopology(cancelled, world.TopologyPlan{ID: "cancelled", ExpectedVersion: 3, Cells: divided(-3)}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled layout accepted: %v", err)
	}
	if got := s.Topology(); got.Version != 3 {
		t.Fatalf("rejected plan changed active layout: %+v", got)
	}
}

func TestConcurrentTopologyChangesKeepConsistentReaders(t *testing.T) {
	ctx := context.Background()
	cfg := config("map", "base")
	cfg.GhostMargin = 3
	w, err := world.New(world.Config{ID: "earth", Spaces: []world.SpaceConfig{cfg}})
	if err != nil {
		t.Fatal(err)
	}
	s, _ := w.Space("map")
	left := spawn(t, s, entity.Spec{Kind: "left", Position: foundation.Vec2{X: -1}})
	right := spawn(t, s, entity.Spec{Kind: "right", Position: foundation.Vec2{X: 1}})
	region, _ := interest.Rectangle(bounds)
	start := make(chan struct{})
	var readers sync.WaitGroup
	for range 3 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			<-start
			observer, err := s.NewCellObserver("base")
			if err != nil {
				t.Error(err)
				return
			}
			if frame, err := observer.Pull(region, func(entity.View) bool { return true }); err != nil || len(frame.Changes) != 2 {
				t.Errorf("initial observer = %+v, %v", frame, err)
			}
			for range 64 {
				views, err := s.Query(region)
				if err != nil || len(views) != 2 || views[0].ID != left || views[1].ID != right {
					t.Errorf("inconsistent world query = %+v, %v", views, err)
					return
				}
				if frame, err := observer.Pull(region, func(entity.View) bool { return true }); err != nil || len(frame.Changes) != 0 {
					t.Errorf("observer saw a partial topology = %+v, %v", frame, err)
					return
				}
				located, err := s.Locate(foundation.Vec2{X: 1})
				if err != nil || (located != "base" && located != "east") {
					t.Errorf("invalid router result %s, %v", located, err)
					return
				}
				if sole := s.Cell(); sole != "base" && sole != "" {
					t.Errorf("invalid sole cell %s", sole)
					return
				}
			}
		}()
	}
	close(start)
	for i := range 32 {
		var layout []partition.Cell
		if i%2 == 0 {
			layout = divided(0)
		} else {
			layout = []partition.Cell{{ID: "base", Bounds: bounds}}
		}
		if _, err := s.ApplyTopology(ctx, world.TopologyPlan{
			ID: fmt.Sprintf("change-%d", i), ExpectedVersion: uint64(i + 1), Cells: layout,
		}); err != nil {
			t.Errorf("writer: %v", err)
			break
		}
	}
	readers.Wait()
}

func TestTopologyConcurrentCellClaimIsUniqueAcrossWorld(t *testing.T) {
	ctx := context.Background()
	w, err := world.New(world.Config{ID: "earth", Spaces: []world.SpaceConfig{
		config("first", "a"), config("second", "b"),
	}})
	if err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	out := make(chan error, 2)
	for _, id := range []foundation.SpaceID{"first", "second"} {
		s, _ := w.Space(id)
		go func() {
			<-start
			_, err := s.ApplyTopology(ctx, world.TopologyPlan{ID: "claim", ExpectedVersion: 1, Cells: []partition.Cell{{ID: "shared", Bounds: bounds}}})
			out <- err
		}()
	}
	close(start)
	a, b := <-out, <-out
	if (a == nil) == (b == nil) || (a != nil && !errors.Is(a, world.ErrTopologyConflict)) ||
		(b != nil && !errors.Is(b, world.ErrTopologyConflict)) {
		t.Fatalf("contended claims = %v and %v", a, b)
	}
}

func divided(x float64) []partition.Cell {
	left, right := bounds, bounds
	left.Max.X, right.Min.X = x, x
	return []partition.Cell{{ID: "base", Bounds: left}, {ID: "east", Bounds: right}}
}

func applyPlan(t *testing.T, s *world.Space, id string, version uint64, cells []partition.Cell) world.Topology {
	t.Helper()
	layout, err := s.ApplyTopology(context.Background(), world.TopologyPlan{ID: id, ExpectedVersion: version, Cells: cells})
	if err != nil {
		t.Fatal(err)
	}
	return layout
}

func assertOwner(t *testing.T, s *world.Space, entity foundation.EntityID, cell foundation.CellID, epoch foundation.Epoch) {
	t.Helper()
	owner, ok := s.Owner(entity)
	if !ok || owner.Cell != cell || owner.Epoch != epoch {
		t.Fatalf("owner of entity %d = %+v, %v. want cell %s epoch %d", entity, owner, ok, cell, epoch)
	}
}

func assertFrameCount(t *testing.T, observer *world.Observer, region interest.Region, allow interest.Visibility, want int) {
	t.Helper()
	frame, err := observer.Pull(region, allow)
	if err != nil || len(frame.Changes) != want {
		t.Fatalf("observer frame = %+v, %v. want %d changes", frame, err, want)
	}
}

func BenchmarkApplyTopologySplit1024(b *testing.B) {
	ctx := context.Background()
	cfg := config("map", "base")
	cfg.GhostMargin = 2
	w, err := world.New(world.Config{ID: "earth", Spaces: []world.SpaceConfig{cfg}})
	if err != nil {
		b.Fatal(err)
	}
	s, _ := w.Space("map")
	for i := range 1024 {
		pos := foundation.Vec2{X: float64(i%32 - 16), Y: float64(i/32 - 16)}
		if _, err := s.Spawn(ctx, entity.Spec{Kind: "npc", Position: pos}); err != nil {
			b.Fatal(err)
		}
	}
	split, merged := divided(0), []partition.Cell{{ID: "base", Bounds: bounds}}
	version := s.Topology().Version
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		b.StopTimer()
		changeID := fmt.Sprintf("split-%d", i)
		b.StartTimer()
		result, err := s.ApplyTopology(ctx, world.TopologyPlan{ID: changeID, ExpectedVersion: version, Cells: split})
		if err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		reset, err := s.ApplyTopology(ctx, world.TopologyPlan{
			ID: fmt.Sprintf("merge-%d", i), ExpectedVersion: result.Version, Cells: merged,
		})
		if err != nil {
			b.Fatal(err)
		}
		version = reset.Version
		b.StartTimer()
	}
}
