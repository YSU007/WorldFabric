package world_test

import (
	"context"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
)

func TestPolygonObserverAcrossCells(t *testing.T) {
	space := setup(t)
	applyPlan(t, space, "split-polygon", 1, divided(0))
	first := spawn(t, space, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: -2, Y: -1}})
	second := spawn(t, space, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: 2, Y: 1}})
	third := spawn(t, space, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: -2, Y: 1}})
	region, err := interest.Polygon([]foundation.Vec2{
		{X: -4, Y: -4}, {X: 4, Y: -4}, {X: 4, Y: 4}, {Y: 4}, {}, {X: -4},
	})
	if err != nil {
		t.Fatal(err)
	}
	observer := space.NewObserver()
	allowed := func(view entity.View) bool { return view.ID != second }
	frame, err := observer.Pull(region, allowed)
	if err != nil || len(frame.Changes) != 1 || frame.Changes[0].ID != first ||
		frame.Changes[0].Kind != interest.Enter {
		t.Fatalf("initial observation = %+v, %v", frame, err)
	}
	if err := space.Apply(context.Background(), entity.Command{Target: third, Kind: entity.Move, Vector: foundation.Vec2{X: 1, Y: 1}}); err != nil {
		t.Fatal(err)
	}
	frame, err = observer.Pull(region, allowed)
	if err != nil || len(frame.Changes) != 1 || frame.Changes[0].ID != third ||
		frame.Changes[0].Kind != interest.Enter {
		t.Fatalf("cross-cell movement into polygon produced %+v, %v", frame, err)
	}
}
