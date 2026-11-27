package world_test

import (
	"context"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/movement"
	"distributed_world_engine/engine/world"
)

func TestSpaceMotionConstraintPreservesOwnershipAndObservation(t *testing.T) {
	ctx := context.Background()
	barriers, err := movement.NewBarriers(bounds, []foundation.Bounds{{
		Min: foundation.Vec2{X: 0, Y: -1},
		Max: foundation.Vec2{X: 0.25, Y: 1},
	}})
	if err != nil {
		t.Fatal(err)
	}
	cfg := config("motion", "")
	cfg.Cells, cfg.GhostMargin, cfg.MotionConstraint = divided(0), 4, barriers
	w, err := world.New(world.Config{ID: "test", Spaces: []world.SpaceConfig{cfg}})
	if err != nil {
		t.Fatal(err)
	}
	s, _ := w.Space("motion")
	blocked := spawn(t, s, entity.Spec{Kind: "blocked", Position: foundation.Vec2{X: -2}, Velocity: foundation.Vec2{X: 6}})
	clear := spawn(t, s, entity.Spec{Kind: "clear", Position: foundation.Vec2{X: -2, Y: 4}, Velocity: foundation.Vec2{X: 6}})
	before, _ := s.Snapshot(blocked)
	assertOwner(t, s, blocked, "base", 1)
	observer := s.NewObserver()
	region, _ := interest.Circle(foundation.Vec2{}, 12)
	allow := func(entity.View) bool { return true }
	if frame, err := observer.Resync(region, allow); err != nil || len(frame.Changes) != 2 {
		t.Fatalf("initial AOI: %+v, %v", frame, err)
	}

	step, err := s.Step(ctx)
	if err != nil || len(step.MotionErrors) != 0 {
		t.Fatalf("fixed step: %+v, %v", step, err)
	}
	after, _ := s.Snapshot(blocked)
	if after.Position != before.Position || after.Velocity != (foundation.Vec2{}) ||
		after.Version != before.Version+1 || after.ViewVersion != before.ViewVersion {
		t.Fatalf("blocked entity published motion or did not stop: %+v", after)
	}
	assertOwner(t, s, blocked, "base", 1)
	assertOwner(t, s, clear, "east", 2)
	value, _ := s.Snapshot(clear)
	if value.Position != (foundation.Vec2{X: 4, Y: 4}) {
		t.Fatalf("open corridor did not integrate: %+v", value)
	}
	frame, err := observer.Pull(region, allow)
	if err != nil || len(frame.Changes) != 1 || frame.Changes[0].ID != clear || frame.Changes[0].Kind != interest.Update {
		t.Fatalf("AOI reported a blocked position update or lost the open one: %+v, %v", frame, err)
	}

	// Authored movement commands can still teleport through point barriers.
	if err := s.Apply(ctx, entity.Command{Target: blocked, Kind: entity.Move, Vector: foundation.Vec2{X: 3}}); err != nil {
		t.Fatal(err)
	}
	assertOwner(t, s, blocked, "east", 2)
}
