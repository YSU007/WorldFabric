package mmo

import (
	"math"
	"time"

	"distributed_world_engine/engine/foundation"
)

// PositionSample is one received observation of an entity.
type PositionSample struct {
	At       time.Time
	Position foundation.Vec2
	Version  foundation.Version
}

// Interpolator keeps the two latest position samples for one entity. Clear it
// on Leave, a stream reset, or an application-defined teleport.
type Interpolator struct {
	previous, latest PositionSample
}

// Push discards out-of-order observations and versions.
func (i *Interpolator) Push(next PositionSample) bool {
	if next.At.IsZero() || !next.Position.Valid() || next.Version == 0 ||
		(!i.latest.At.IsZero() && (!next.At.After(i.latest.At) || next.Version < i.latest.Version)) {
		return false
	}
	i.previous, i.latest = i.latest, next
	return true
}

// PositionAt samples a delayed rendering clock. It holds the nearest position
// outside the buffered interval so an interrupted stream cannot move the entity.
func (i Interpolator) PositionAt(at time.Time) (foundation.Vec2, bool) {
	switch {
	case i.latest.At.IsZero():
		return foundation.Vec2{}, false
	case i.previous.At.IsZero() || !at.Before(i.latest.At):
		return i.latest.Position, true
	case !at.After(i.previous.At):
		return i.previous.Position, true
	}
	mix := float64(at.Sub(i.previous.At)) / float64(i.latest.At.Sub(i.previous.At))
	return foundation.Vec2{
		X: math.FMA(i.previous.Position.X, 1-mix, mix*i.latest.Position.X),
		Y: math.FMA(i.previous.Position.Y, 1-mix, mix*i.latest.Position.Y),
	}, true
}
