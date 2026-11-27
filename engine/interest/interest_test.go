package interest

import (
	"math"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

func TestCircleBoundaries(t *testing.T) {
	area, err := Circle(foundation.Vec2{}, 5)
	if err != nil {
		t.Fatal(err)
	}
	if !area.Contains(foundation.Vec2{X: 3, Y: 4}) || area.Contains(foundation.Vec2{X: 4, Y: 4}) {
		t.Fatal("circle did not filter by radial distance")
	}
	for _, radius := range []float64{-1, math.NaN(), math.Inf(1)} {
		if _, err := Circle(foundation.Vec2{}, radius); err == nil {
			t.Fatalf("accepted radius %v", radius)
		}
	}
}

func TestObserverDiff(t *testing.T) {
	var tracker Tracker
	frame := tracker.Diff([]entity.View{{ID: 2, Version: 1}, {ID: 1, Version: 1}}, true)
	if !frame.Reset || len(frame.Changes) != 2 || frame.Changes[0].ID != 1 || frame.Changes[1].ID != 2 ||
		frame.Changes[0].View.ID != 1 || frame.Changes[1].View.ID != 2 {
		t.Fatalf("snapshot = %+v", frame)
	}
	frame = tracker.Diff([]entity.View{{ID: 2, Version: 2}}, false)
	if len(frame.Changes) != 2 || frame.Changes[0].Kind != Leave || frame.Changes[0].View != nil ||
		frame.Changes[1].Kind != Update || frame.Changes[1].View.Version != 2 {
		t.Fatalf("delta = %+v", frame)
	}
	if frame := tracker.Diff([]entity.View{{ID: 2, Version: 2}}, false); len(frame.Changes) != 0 {
		t.Fatalf("unchanged state produced delta: %+v", frame)
	}
}
