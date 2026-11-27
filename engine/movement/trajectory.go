// Package movement models positions as a function of simulation time.
package movement

import (
	"errors"
	"math"
	"sort"
	"time"

	"distributed_world_engine/engine/foundation"
)

var ErrTrajectory = errors.New("invalid movement trajectory")

type Waypoint struct {
	At       time.Time       `json:"at"`
	Position foundation.Vec2 `json:"position"`
}

type Trajectory struct {
	Waypoints []Waypoint `json:"waypoints"`
}

// Build distributes travel time over the ordered segments at the given speed.
// Deadlines are rounded up to nanoseconds, preserving a strictly increasing
// event sequence. Consecutive points must differ.
func Build(points []foundation.Vec2, startsAt time.Time, speed float64) (Trajectory, error) {
	if len(points) < 2 || startsAt.IsZero() || !points[0].Valid() || !(speed > 0) || math.IsInf(speed, 0) {
		return Trajectory{}, ErrTrajectory
	}
	path := make([]Waypoint, 0, len(points))
	path = append(path, Waypoint{At: startsAt.UTC(), Position: points[0]})
	var elapsed time.Duration
	for i, p := range points[1:] {
		previous := points[i]
		if !p.Valid() || p == previous {
			return Trajectory{}, ErrTrajectory
		}
		ns := math.Ceil(math.Hypot(p.X-previous.X, p.Y-previous.Y) / speed * float64(time.Second))
		if math.IsInf(ns, 0) || ns >= float64(math.MaxInt64) {
			return Trajectory{}, ErrTrajectory
		}
		duration := max(time.Nanosecond, time.Duration(ns))
		if elapsed > math.MaxInt64-duration {
			return Trajectory{}, ErrTrajectory
		}
		elapsed += duration
		at := path[0].At.Add(elapsed)
		if !at.After(path[len(path)-1].At) {
			return Trajectory{}, ErrTrajectory
		}
		path = append(path, Waypoint{At: at, Position: p})
	}
	return Trajectory{Waypoints: path}, nil
}

func (t Trajectory) Valid() bool {
	if len(t.Waypoints) == 0 {
		return false
	}
	start := t.Waypoints[0].At
	for i, point := range t.Waypoints {
		if point.At.IsZero() || !point.Position.Valid() ||
			(i > 0 && (!point.At.After(t.Waypoints[i-1].At) || !start.Add(point.At.Sub(start)).Equal(point.At))) {
			return false
		}
	}
	return true
}

// PositionAt uses linear interpolation between validated waypoints. It clamps
// before departure and after arrival.
func (t Trajectory) PositionAt(at time.Time) (foundation.Vec2, bool) {
	if len(t.Waypoints) == 0 {
		return foundation.Vec2{}, false
	}
	i := t.nextIndex(at)
	switch {
	case i == 0:
		return t.Waypoints[0].Position, true
	case i == len(t.Waypoints):
		return t.Waypoints[i-1].Position, true
	default:
		before, after := t.Waypoints[i-1], t.Waypoints[i]
		fraction := float64(at.Sub(before.At)) / float64(after.At.Sub(before.At))
		return foundation.Vec2{
			X: interpolate(before.Position.X, after.Position.X, fraction),
			Y: interpolate(before.Position.Y, after.Position.Y, fraction),
		}, true
	}
}

// NextEvent returns the first waypoint strictly after the specified time.
func (t Trajectory) NextEvent(at time.Time) (Waypoint, bool) {
	i := t.nextIndex(at)
	if i == len(t.Waypoints) {
		return Waypoint{}, false
	}
	return t.Waypoints[i], true
}

func (t Trajectory) nextIndex(at time.Time) int {
	return sort.Search(len(t.Waypoints), func(i int) bool { return t.Waypoints[i].At.After(at) })
}

func interpolate(a, b, t float64) float64 {
	if math.Signbit(a) == math.Signbit(b) {
		return math.FMA(b-a, t, a)
	}
	return a*(1-t) + b*t
}
