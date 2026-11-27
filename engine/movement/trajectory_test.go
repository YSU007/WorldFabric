package movement

import (
	"errors"
	"math"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
)

func TestTimedTrajectoryInterpolatesAndReportsNextWaypoint(t *testing.T) {
	start := time.Unix(100, 0).UTC()
	path, err := Build([]foundation.Vec2{{}, {X: 3, Y: 4}, {X: 13, Y: 4}}, start, 2)
	if err != nil || !path.Valid() {
		t.Fatalf("path = %+v, %v", path, err)
	}
	for _, sample := range []struct {
		elapsed time.Duration
		want    foundation.Vec2
	}{
		{-time.Second, foundation.Vec2{}},
		{1250 * time.Millisecond, foundation.Vec2{X: 1.5, Y: 2}},
		{2500 * time.Millisecond, foundation.Vec2{X: 3, Y: 4}},
		{5 * time.Second, foundation.Vec2{X: 8, Y: 4}},
		{10 * time.Second, foundation.Vec2{X: 13, Y: 4}},
	} {
		position, ok := path.PositionAt(start.Add(sample.elapsed))
		if !ok || position != sample.want {
			t.Fatalf("sample at %s = %+v, %v. want %+v", sample.elapsed, position, ok, sample.want)
		}
	}
	first := path.Waypoints[1]
	if got, ok := path.NextEvent(start); !ok || got != first ||
		!got.At.Equal(start.Add(2500*time.Millisecond)) {
		t.Fatalf("departure next waypoint = %+v, %v", got, ok)
	}
	last := path.Waypoints[2]
	if got, ok := path.NextEvent(first.At); !ok || got != last || !got.At.Equal(start.Add(7500*time.Millisecond)) {
		t.Fatalf("next waypoint at the turn = %+v, %v", got, ok)
	}
	if _, ok := path.NextEvent(last.At); ok {
		t.Fatal("arrival event repeated at the same time")
	}
}

func TestTrajectoryRejectsInvalidTimeAndKeepsNanosecondOrder(t *testing.T) {
	start := time.Unix(2, 0).UTC()
	if _, err := Build([]foundation.Vec2{{}, {X: 1}}, start, 0); !errors.Is(err, ErrTrajectory) {
		t.Fatalf("zero speed = %v", err)
	}
	if _, err := Build([]foundation.Vec2{{}, {}}, start, 1); !errors.Is(err, ErrTrajectory) {
		t.Fatalf("consecutive duplicate waypoints = %v", err)
	}
	if _, err := Build([]foundation.Vec2{{}, {X: math.MaxFloat64}}, start, 1); !errors.Is(err, ErrTrajectory) {
		t.Fatalf("overflowing deadline = %v", err)
	}
	path, err := Build([]foundation.Vec2{{}, {X: 1}, {X: 2}}, start, 1e12)
	if err != nil || !path.Valid() || !path.Waypoints[2].At.Equal(start.Add(2*time.Nanosecond)) {
		t.Fatalf("short segments cannot share a deadline: %+v, %v", path, err)
	}
}
