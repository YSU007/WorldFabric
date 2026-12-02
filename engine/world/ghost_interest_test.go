package world_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
)

func TestGhostLeasesShareOneProjectionAcrossOwnershipChanges(t *testing.T) {
	ctx := context.Background()
	s := ghostSpace(t, 4, 2, simulation.FixedTick)
	id := spawn(t, s, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: -1}, Components: map[string]entity.Component{
		"public": {Public: true, Data: []byte("seen")}, "private": {Data: []byte("owner-only")},
	}})
	region, err := interest.Circle(foundation.Vec2{X: -3}, 2)
	if err != nil {
		t.Fatal(err)
	}
	left := subscribeGhostRegion(t, s, "middle", region)
	right := subscribeGhostRegion(t, s, "middle", region)
	explicit, err := s.RetainGhost(ctx, "middle", id)
	if err != nil {
		t.Fatal(err)
	}
	initial := requireGhost(t, s, "middle", id, true)
	if string(initial.View.Components["public"]) != "seen" || initial.View.Components["private"] != nil {
		t.Fatalf("wrong initial projection: %+v", initial.View)
	}
	moveGhostSubject(t, s, id, -4)
	var closers sync.WaitGroup
	for range 2 {
		closers.Add(1)
		go func() {
			defer closers.Done()
			left.Close()
		}()
	}
	closers.Wait()
	explicit.Close()
	if r := requireGhost(t, s, "middle", id, true); r.View.Position.X != -4 || r.Epoch != initial.Epoch {
		t.Fatalf("remaining region did not retain the original mirror: %+v", r)
	}
	overlapping, err := interest.Rectangles(bounds, foundation.Bounds{
		Min: foundation.Vec2{X: -8, Y: -1}, Max: foundation.Vec2{X: 12, Y: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	views, err := s.QueryCell("middle", overlapping)
	if err != nil || len(views) != 1 || views[0].ID != id {
		t.Fatalf("overlapping reasons returned duplicate or missing projections: %+v, %v", views, err)
	}

	localLease, err := s.RetainGhost(ctx, "middle", id)
	if err != nil {
		t.Fatal(err)
	}
	moveGhostSubject(t, s, id, 8)
	requireGhost(t, s, "middle", id, false)
	views, err = s.QueryCell("middle", overlapping)
	if err != nil || len(views) != 1 || views[0].ID != id || views[0].Position.X != 8 {
		t.Fatalf("promoted Real has stale or duplicate local mirror: %+v, %v", views, err)
	}
	moveGhostSubject(t, s, id, -12)
	if r := requireGhost(t, s, "middle", id, true); r.View.Position.X != -12 || r.Epoch != initial.Epoch+2 {
		t.Fatalf("explicit reason was lost while the entity was local: %+v", r)
	}
	localLease.Close()
	requireGhost(t, s, "middle", id, false)
	moveGhostSubject(t, s, id, -4)
	requireGhost(t, s, "middle", id, true)
	if err := s.Apply(ctx, entity.Command{Target: id, Kind: entity.Despawn}); err != nil {
		t.Fatal(err)
	}
	requireGhost(t, s, "middle", id, false)
	next := spawn(t, s, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: -4}})
	requireGhost(t, s, "middle", next, true)
	right.Close()
	requireGhost(t, s, "middle", next, false)
}

func TestGhostPredictionReplacesAndExpiresOnLogicalBoundaries(t *testing.T) {
	for _, fixture := range []struct {
		mode   simulation.Mode
		expiry time.Duration
	}{
		{simulation.EventDriven, 2500 * time.Millisecond},
		{simulation.Hybrid, 3 * time.Second},
		{simulation.FixedTick, 3 * time.Second},
	} {
		t.Run(string(fixture.mode), func(t *testing.T) {
			ctx := context.Background()
			s := ghostSpace(t, 1, 0, fixture.mode)
			id := spawn(t, s, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: -20}, Velocity: foundation.Vec2{X: 1}})
			before, _ := s.Snapshot(id)
			point := foundation.Vec2{X: 4}
			first := world.GhostPrediction{MovementVersion: 1, ExpiresAt: foundation.SimTime(time.Second),
				Footprint: []foundation.Bounds{{Min: point, Max: point}}}
			if err := s.SetGhostPrediction(ctx, id, first); err != nil {
				t.Fatal(err)
			}
			requireGhost(t, s, "middle", id, true)
			footprint, err := world.GhostPathFootprint([]foundation.Vec2{{X: 20}, {X: 24, Y: 2}}, 1)
			if err != nil {
				t.Fatal(err)
			}
			replacement := world.GhostPrediction{MovementVersion: 2, ExpiresAt: foundation.SimTime(2500 * time.Millisecond), Footprint: footprint}
			if err := s.SetGhostPrediction(ctx, id, replacement); err != nil {
				t.Fatalf("replacing a prediction should reuse budget: %v", err)
			}
			requireGhost(t, s, "middle", id, false)
			mirror := requireGhost(t, s, "east", id, true)
			if mirror.View.Position != before.Position || mirror.View.Version != before.ViewVersion {
				t.Fatalf("forecast changed the authoritative observation: %+v", mirror)
			}
			if err := s.SetGhostPrediction(ctx, id, first); !errors.Is(err, world.ErrGhostPredictionStale) {
				t.Fatalf("older prediction replaced the active path: %v", err)
			}
			gameplay, err := s.Schedule(ctx, foundation.SimTime(4*time.Second), entity.Command{
				Target: id, Kind: entity.SetComponent, Key: "timer", Component: entity.Component{Public: true, Data: []byte("fired")},
			})
			if err != nil {
				t.Fatal(err)
			}
			var last foundation.SimTime
			for last < foundation.SimTime(fixture.expiry) {
				step, err := s.Step(ctx)
				if err != nil || len(step.Events) != 0 || step.Time <= last {
					t.Fatalf("prediction deadline was exposed as a gameplay event: %+v, %v", step, err)
				}
				last = step.Time
				if fixture.mode == simulation.EventDriven && step.Time != foundation.SimTime(fixture.expiry) {
					t.Fatalf("cancelled expiry produced an event-only boundary: %+v", step)
				}
				if step.Time >= foundation.SimTime(fixture.expiry) {
					if step.Time != foundation.SimTime(fixture.expiry) {
						t.Fatalf("wrong expiry boundary: %v", step.Time)
					}
					break
				}
				requireGhost(t, s, "east", id, true)
			}
			requireGhost(t, s, "east", id, false)
			state, _ := s.Snapshot(id)
			if fixture.mode == simulation.EventDriven && state.Position != before.Position ||
				fixture.mode != simulation.EventDriven && (state.Position.X != before.Position.X+3 || state.Version != before.Version+3) {
				t.Fatalf("ghost expiry changed authoritative motion or integration boundaries: %+v", state)
			}
			replacement.ExpiresAt = foundation.SimTime(5 * time.Second)
			if err := s.SetGhostPrediction(ctx, id, replacement); !errors.Is(err, world.ErrGhostPredictionStale) {
				t.Fatalf("expired version could reacquire a mirror: %v", err)
			}
			lease, err := s.RetainGhost(ctx, "east", id)
			if err != nil {
				t.Fatalf("expiry did not free prediction budget: %v", err)
			}
			for {
				step, err := s.Step(ctx)
				if err != nil || step.Time > foundation.SimTime(4*time.Second) || step.Time <= last {
					t.Fatalf("gameplay event was skipped: %+v, %v", step, err)
				}
				last = step.Time
				if len(step.Events) != 0 {
					if step.Events[0].ID != gameplay || step.Events[0].Err != nil {
						t.Fatalf("wrong gameplay event: %+v", step.Events)
					}
					break
				}
			}
			if got := requireGhost(t, s, "east", id, true); string(got.View.Components["timer"]) != "fired" {
				t.Fatalf("explicit mirror missed gameplay update: %+v", got)
			}
			lease.Close()
		})
	}
}

func TestGhostTopologyDropsRemovedTargetsAndRemapsPrediction(t *testing.T) {
	ctx := context.Background()
	s := ghostSpace(t, 3, 0, simulation.EventDriven)
	id := spawn(t, s, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: -10}})
	region, err := interest.Circle(foundation.Vec2{X: -10}, 1)
	if err != nil {
		t.Fatal(err)
	}
	stale := subscribeGhostRegion(t, s, "middle", region)
	lease, err := s.RetainGhost(ctx, "east", id)
	if err != nil {
		t.Fatal(err)
	}
	point := foundation.Vec2{X: 4}
	path := []foundation.Bounds{{Min: point, Max: point}}
	if err := s.SetGhostPrediction(ctx, id, world.GhostPrediction{MovementVersion: 1,
		ExpiresAt: foundation.SimTime(time.Minute), Footprint: path}); err != nil {
		t.Fatal(err)
	}
	// Topology rebuild must use its own copy of the submitted footprint.
	path[0] = foundation.Bounds{Min: foundation.Vec2{X: 20}, Max: foundation.Vec2{X: 20}}
	if _, err := s.RetainGhost(ctx, "east", id); !errors.Is(err, world.ErrGhostInterestCapacity) {
		t.Fatalf("registration cap was ignored: %v", err)
	}
	before := s.Topology()
	merged := []partition.Cell{{ID: "west", Bounds: ghostCellBounds(-64, 16)}, {ID: "east", Bounds: ghostCellBounds(16, 64)}}
	plan := world.TopologyPlan{ID: "merge", ExpectedVersion: before.Version, Cells: merged}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.ApplyTopology(canceled, plan); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled topology = %v", err)
	}
	requireGhost(t, s, "middle", id, true)
	if _, err := s.ApplyTopology(ctx, plan); err != nil {
		t.Fatal(err)
	}
	requireGhost(t, s, "middle", id, false)
	requireGhost(t, s, "east", id, true)
	if _, err := s.ApplyTopology(ctx, world.TopologyPlan{ID: "split", ExpectedVersion: before.Version + 1, Cells: before.Cells}); err != nil {
		t.Fatal(err)
	}
	requireGhost(t, s, "middle", id, true)
	current := subscribeGhostRegion(t, s, "middle", region)
	stale.Close()
	if err := s.SetGhostPrediction(ctx, id, world.GhostPrediction{MovementVersion: 2}); err != nil {
		t.Fatal(err)
	}
	requireGhost(t, s, "middle", id, true)
	current.Close()
	requireGhost(t, s, "middle", id, false)
	step, err := s.Step(ctx)
	if err != nil || step.Time != 0 {
		t.Fatalf("cancelled prediction left a pending event: %+v, %v", step, err)
	}
	lease.Close()
	requireGhost(t, s, "east", id, false)
}

func TestGhostRegistrationHonorsCancellationAndDespawnFreesBudget(t *testing.T) {
	ctx := context.Background()
	s := ghostSpace(t, 1, 0, simulation.FixedTick)
	id := spawn(t, s, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: -20}})
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.RetainGhost(canceled, "east", id); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled retain = %v", err)
	}
	region, _ := interest.Rectangle(bounds)
	if _, err := s.SubscribeGhostRegion(canceled, "east", region); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled subscription = %v", err)
	}
	if err := s.SetGhostPrediction(canceled, id, world.GhostPrediction{MovementVersion: 1}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled prediction = %v", err)
	}
	old, err := s.RetainGhost(ctx, "east", id)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(ctx, entity.Command{Target: id, Kind: entity.Despawn}); err != nil {
		t.Fatal(err)
	}
	newID := spawn(t, s, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: -20}})
	newLease, err := s.RetainGhost(ctx, "east", newID)
	if err != nil {
		t.Fatalf("despawn did not free explicit lease budget: %v", err)
	}
	old.Close()
	requireGhost(t, s, "east", newID, true)
	newLease.Close()
	requireGhost(t, s, "east", newID, false)
	if _, err := setup(t).RetainGhost(ctx, "cell", id); !errors.Is(err, world.ErrGhostInterestDisabled) {
		t.Fatalf("additional ghost sources should default to disabled: %v", err)
	}
}

func ghostSpace(t *testing.T, limit int, margin float64, mode simulation.Mode) *world.Space {
	t.Helper()
	cfg := config("map", "")
	cfg.Mode, cfg.GhostMargin, cfg.GhostInterestLimit, cfg.EventLimit = mode, margin, limit, 1
	cfg.Cells = []partition.Cell{
		{ID: "west", Bounds: ghostCellBounds(-64, 0)}, {ID: "middle", Bounds: ghostCellBounds(0, 16)},
		{ID: "east", Bounds: ghostCellBounds(16, 64)},
	}
	w, err := world.New(world.Config{ID: "earth", Spaces: []world.SpaceConfig{cfg}})
	if err != nil {
		t.Fatal(err)
	}
	s, _ := w.Space("map")
	return s
}

func ghostCellBounds(left, right float64) foundation.Bounds {
	return foundation.Bounds{Min: foundation.Vec2{X: left, Y: bounds.Min.Y}, Max: foundation.Vec2{X: right, Y: bounds.Max.Y}}
}

func requireGhost(t *testing.T, s *world.Space, cell foundation.CellID, id foundation.EntityID, want bool) ghost.Replica {
	t.Helper()
	r, found := s.Ghost(cell, id)
	if found != want {
		t.Fatalf("Ghost(%s, %d) = %+v, %v, want presence %v", cell, id, r, found, want)
	}
	return r
}

func moveGhostSubject(t *testing.T, s *world.Space, id foundation.EntityID, x float64) {
	t.Helper()
	if err := s.Apply(context.Background(), entity.Command{Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: x}}); err != nil {
		t.Fatal(err)
	}
}

func subscribeGhostRegion(t *testing.T, s *world.Space, target foundation.CellID, region interest.Region) *world.GhostLease {
	t.Helper()
	lease, err := s.SubscribeGhostRegion(context.Background(), target, region)
	if err != nil {
		t.Fatal(err)
	}
	return lease
}
