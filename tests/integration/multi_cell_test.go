package integration_test

import (
	"context"
	"errors"
	"math"
	"slices"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/world"
)

const (
	west      foundation.CellID = "west"
	east      foundation.CellID = "east"
	boundaryX                   = 3
)

func multiCellSpace(t *testing.T) *world.Space {
	t.Helper()
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -20, Y: -12}, Max: foundation.Vec2{X: 20, Y: 12}}
	w, err := world.New(world.Config{ID: "world", Spaces: []world.SpaceConfig{{
		ID: "map", Bounds: bounds, ChunkSize: 8, IndexSize: 1,
		TickInterval: time.Second, EventLimit: 16, GhostMargin: 2,
		Cells: []partition.Cell{
			{ID: west, Bounds: foundation.Bounds{Min: bounds.Min, Max: foundation.Vec2{X: boundaryX, Y: bounds.Max.Y}}},
			{ID: east, Bounds: foundation.Bounds{Min: foundation.Vec2{X: boundaryX, Y: bounds.Min.Y}, Max: bounds.Max}},
		},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	s, ok := w.Space("map")
	if !ok {
		t.Fatal("space missing")
	}
	return s
}

func assertOwner(t *testing.T, s *world.Space, id foundation.EntityID, cell foundation.CellID, epoch foundation.Epoch) {
	t.Helper()
	owner, ok := s.Owner(id)
	if !ok || owner.Cell != cell || owner.Epoch != epoch {
		t.Fatalf("owner(%d) = %+v, %t, want %s at epoch %d", id, owner, ok, cell, epoch)
	}
}

func assertFrame(t *testing.T, frame interest.Frame, id foundation.EntityID, kind interest.ChangeKind) interest.Change {
	t.Helper()
	if len(frame.Changes) != 1 || frame.Changes[0].ID != id || frame.Changes[0].Kind != kind {
		t.Fatalf("changes = %+v, want one %s for %d", frame.Changes, kind, id)
	}
	return frame.Changes[0]
}

func TestGhostLifecycleAndClientContinuity(t *testing.T) {
	ctx := context.Background()
	s := multiCellSpace(t)
	id, err := s.Spawn(ctx, entity.Spec{
		Kind: "traveler", Position: foundation.Vec2{X: -2},
		Components: map[string]entity.Component{
			"name":   {Public: true, Data: []byte("traveler")},
			"secret": {Data: []byte("initial secret")},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	assertOwner(t, s, id, west, 1)
	if g, ok := s.Ghost(east, id); ok {
		t.Fatalf("spawn outside margin created ghost: %+v", g)
	}

	apply := func(c entity.Command) {
		t.Helper()
		c.Target = id
		if err := s.Apply(ctx, c); err != nil {
			t.Fatal(err)
		}
	}
	apply(entity.Command{Kind: entity.Move, Vector: foundation.Vec2{X: 1}})
	assertOwner(t, s, id, west, 1)

	firstGhost, ok := s.Ghost(east, id)
	if !ok || firstGhost.Owner != west || firstGhost.Epoch != 1 ||
		firstGhost.View.Position.X != 1 || string(firstGhost.View.Components["name"]) != "traveler" {
		t.Fatalf("ghost at margin = %+v, %t", firstGhost, ok)
	}
	if _, ok := firstGhost.View.Components["secret"]; ok {
		t.Fatal("private component copied into ghost")
	}
	firstGhost.View.Components["name"][0] = '!'
	if reloaded, _ := s.Ghost(east, id); string(reloaded.View.Components["name"]) != "traveler" {
		t.Fatal("ghost read aliases authoritative replica data")
	}

	area, err := interest.Circle(foundation.Vec2{X: 2}, 2)
	if err != nil {
		t.Fatal(err)
	}
	observer, err := s.NewCellObserver(east)
	if err != nil {
		t.Fatal(err)
	}
	allow := func(entity.View) bool { return true }
	snapshot, err := observer.Resync(area, allow)
	if err != nil || !snapshot.Reset {
		t.Fatalf("east observer snapshot = %+v, %v", snapshot, err)
	}
	assertFrame(t, snapshot, id, interest.Enter)
	pull := func() interest.Frame {
		t.Helper()
		frame, err := observer.Pull(area, allow)
		if err != nil {
			t.Fatal(err)
		}
		return frame
	}

	apply(entity.Command{Kind: entity.SetComponent, Key: "name", Component: entity.Component{Public: true, Data: []byte("renamed")}})
	update := assertFrame(t, pull(), id, interest.Update)
	if update.View == nil || update.Version <= firstGhost.View.Version ||
		string(update.View.Components["name"]) != "renamed" {
		t.Fatalf("public update = %+v", update)
	}
	apply(entity.Command{Kind: entity.SetComponent, Key: "secret", Component: entity.Component{Data: []byte("private after update")}})
	if frame := pull(); len(frame.Changes) != 0 {
		t.Fatalf("private write advanced public frame: %+v", frame)
	}
	chunkBefore, err := s.ChunkAt(foundation.Vec2{X: 1})
	if err != nil {
		t.Fatal(err)
	}
	if v, err := s.WriteChunk(ctx, chunkBefore, 0, []byte("terrain")); err != nil || v != 1 {
		t.Fatalf("write terrain = %d, %v", v, err)
	}

	timer, err := s.Schedule(ctx, foundation.SimTime(2*time.Second), entity.Command{
		Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	apply(entity.Command{Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2}})
	tick, err := s.Step(ctx)
	if err != nil || len(tick.Events) != 0 || len(tick.MotionErrors) != 0 {
		t.Fatalf("first step = %+v, %v", tick, err)
	}
	assertOwner(t, s, id, east, 2)
	current, ok := s.Snapshot(id)
	if !ok || current.ID != id || current.Position.X != boundaryX ||
		string(current.Components["secret"].Data) != "private after update" {
		t.Fatalf("real at boundary = %+v, %t", current, ok)
	}
	if _, ok := s.Ghost(east, id); ok {
		t.Fatal("destination kept ghost after becoming real")
	}
	if g, ok := s.Ghost(west, id); !ok || g.Owner != east || g.Epoch != 2 || g.View.ID != id {
		t.Fatalf("source ghost after crossing = %+v, %t", g, ok)
	}
	crossing := assertFrame(t, pull(), id, interest.Update)
	if crossing.View == nil || crossing.View.Position.X != boundaryX {
		t.Fatalf("crossing change = %+v", crossing)
	}
	chunkAtBoundary, err := s.ChunkAt(current.Position)
	terrain, found := s.ReadChunk(chunkAtBoundary)
	if err != nil || chunkBefore != chunkAtBoundary || !found || string(terrain.Data) != "terrain" || terrain.Version != 1 {
		t.Fatalf("crossing altered chunk key or terrain: before=%+v after=%+v chunk=%+v found=%t err=%v",
			chunkBefore, chunkAtBoundary, terrain, found, err)
	}

	tick, err = s.Step(ctx)
	if err != nil || len(tick.MotionErrors) != 0 || len(tick.Events) != 1 ||
		tick.Events[0].ID != timer || tick.Events[0].Err != nil {
		t.Fatalf("targeted event after crossing = %+v, %v", tick, err)
	}
	assertOwner(t, s, id, west, 3)
	assertFrame(t, pull(), id, interest.Update)
	if g, ok := s.Ghost(east, id); !ok || g.Owner != west || g.Epoch != 3 || g.View.Position.X != 1 {
		t.Fatalf("ghost after returning to source = %+v, %t", g, ok)
	}
	if _, ok := s.Ghost(west, id); ok {
		t.Fatal("west retained both real and ghost")
	}

	apply(entity.Command{Kind: entity.Move, Vector: foundation.Vec2{X: -5}})
	assertOwner(t, s, id, west, 3)
	if _, ok := s.Ghost(east, id); ok {
		t.Fatal("ghost survived departure from margin")
	}
	assertFrame(t, pull(), id, interest.Leave)
	apply(entity.Command{Kind: entity.Move, Vector: foundation.Vec2{X: 1}})
	assertFrame(t, pull(), id, interest.Enter)

	apply(entity.Command{Kind: entity.Despawn})
	if _, ok := s.Owner(id); ok {
		t.Fatal("despawned entity has an owner")
	}
	if _, ok := s.Ghost(east, id); ok {
		t.Fatal("despawned entity has a ghost")
	}
	if views, err := s.Query(area); err != nil || len(views) != 0 {
		t.Fatalf("global query after despawn = %+v, %v", views, err)
	}
	assertFrame(t, pull(), id, interest.Leave)
}

func TestCellAndGlobalQueriesAtExactBoundary(t *testing.T) {
	ctx := context.Background()
	s := multiCellSpace(t)
	westPoint := foundation.Vec2{X: math.Nextafter(boundaryX, math.Inf(-1))}
	eastPoint := foundation.Vec2{X: boundaryX}
	for _, tc := range []struct {
		position foundation.Vec2
		cell     foundation.CellID
	}{{westPoint, west}, {eastPoint, east}, {foundation.Vec2{X: -20, Y: -12}, west}} {
		cell, err := s.Locate(tc.position)
		if err != nil || cell != tc.cell {
			t.Fatalf("locate %+v = %s, %v, want %s", tc.position, cell, err, tc.cell)
		}
	}
	if _, err := s.Locate(foundation.Vec2{X: 20}); !errors.Is(err, world.ErrOutOfWorld) {
		t.Fatalf("locate at world max = %v", err)
	}
	eastID, err := s.Spawn(ctx, entity.Spec{Kind: "boundary", Position: eastPoint})
	if err != nil {
		t.Fatal(err)
	}
	westID, err := s.Spawn(ctx, entity.Spec{Kind: "before", Position: westPoint})
	if err != nil {
		t.Fatal(err)
	}
	assertOwner(t, s, eastID, east, 1)
	assertOwner(t, s, westID, west, 1)

	assertIDs := func(views []entity.View, err error, want ...foundation.EntityID) {
		t.Helper()
		got := make([]foundation.EntityID, 0, len(views))
		for _, view := range views {
			got = append(got, view.ID)
		}
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("query IDs = %v, %v, want %v", got, err, want)
		}
	}
	point, err := interest.Rectangle(foundation.Bounds{Min: eastPoint, Max: eastPoint})
	if err != nil {
		t.Fatal(err)
	}
	views, err := s.Query(point)
	assertIDs(views, err, eastID)
	views, err = s.QueryCell(west, point)
	assertIDs(views, err, eastID)

	both, err := interest.Rectangle(foundation.Bounds{Min: westPoint, Max: eastPoint})
	if err != nil {
		t.Fatal(err)
	}
	views, err = s.Query(both)
	assertIDs(views, err, eastID, westID)
	for _, cell := range []foundation.CellID{west, east} {
		views, err = s.QueryCell(cell, both)
		assertIDs(views, err, eastID, westID)
	}
}

func TestConcurrentCrossingsConserveGlobalEntity(t *testing.T) {
	ctx := context.Background()
	s := multiCellSpace(t)
	id, err := s.Spawn(ctx, entity.Spec{Kind: "subject", Position: foundation.Vec2{X: 2}})
	if err != nil {
		t.Fatal(err)
	}
	area, err := interest.Circle(foundation.Vec2{X: 3}, 2)
	if err != nil {
		t.Fatal(err)
	}
	const moves = 256
	start := make(chan struct{})
	var workers sync.WaitGroup
	workers.Add(1)
	go func() {
		defer workers.Done()
		<-start
		for i := range moves {
			x := float64(4 - 2*(i%2))
			if err := s.Apply(ctx, entity.Command{Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: x}}); err != nil {
				t.Errorf("move %d: %v", i, err)
				return
			}
		}
	}()
	for range 3 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			var previous foundation.Version
			for range moves {
				views, err := s.Query(area)
				if err != nil || len(views) != 1 || views[0].ID != id || views[0].Version < previous {
					t.Errorf("global query regressed, duplicated, or lost an entity: %+v, %v", views, err)
					return
				}
				previous = views[0].Version
			}
		}()
	}
	close(start)
	workers.Wait()
	assertOwner(t, s, id, west, moves+1)
}
