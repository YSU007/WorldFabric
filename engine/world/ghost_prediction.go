package world

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/simulation"
)

var (
	ErrInvalidGhostPrediction = errors.New("invalid ghost prediction")
	ErrGhostPredictionStale   = errors.New("ghost prediction movement version did not advance")
)

// MaxGhostFootprint bounds the number of rectangles in a predicted path.
const MaxGhostFootprint = 64

// GhostPrediction supplies a replaceable lookahead footprint, computed by a
// movement or profile policy. Reals remain at their authoritative positions.
// An empty footprint and zero expiry cancel the previous prediction.
type GhostPrediction struct {
	MovementVersion foundation.Version
	ExpiresAt       foundation.SimTime
	Footprint       []foundation.Bounds
}

type pathGhostInterest struct {
	version   foundation.Version
	footprint []foundation.Bounds
	targets   []foundation.CellID
	event     simulation.EventID
}

// GhostPathFootprint builds conservative rectangles around path segments.
// Padding expands each segment on both axes. A policy can submit tighter or
// different bounds through GhostPrediction directly.
func GhostPathFootprint(points []foundation.Vec2, padding float64) ([]foundation.Bounds, error) {
	if len(points) < 2 || len(points)-1 > MaxGhostFootprint || padding < 0 || math.IsNaN(padding) || math.IsInf(padding, 0) {
		return nil, ErrInvalidGhostPrediction
	}
	footprint := make([]foundation.Bounds, len(points)-1)
	for i := range footprint {
		from, to := points[i], points[i+1]
		bounds := foundation.Bounds{
			Min: foundation.Vec2{X: min(from.X, to.X) - padding, Y: min(from.Y, to.Y) - padding},
			Max: foundation.Vec2{X: max(from.X, to.X) + padding, Y: max(from.Y, to.Y) + padding},
		}
		if !bounds.Valid() {
			return nil, ErrInvalidGhostPrediction
		}
		footprint[i] = bounds
	}
	return footprint, nil
}

// SetGhostPrediction replaces one entity's prediction. Its movement version
// must advance even after a previous prediction was cancelled or expired.
// Expiry uses the Space clock. Event-driven Spaces can advance to an expiry
// even while gameplay is idle. Fixed and hybrid Spaces retire at the first
// existing simulation boundary at or after the deadline, preserving motion
// integration. Expiries use independent capacity from gameplay timers.
func (s *Space) SetGhostPrediction(ctx context.Context, id foundation.EntityID, prediction GhostPrediction) error {
	active := len(prediction.Footprint) != 0
	if prediction.MovementVersion == 0 || len(prediction.Footprint) > MaxGhostFootprint || (!active && prediction.ExpiresAt != 0) {
		return ErrInvalidGhostPrediction
	}
	for _, bounds := range prediction.Footprint {
		if !bounds.Valid() {
			return ErrInvalidGhostPrediction
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	g := s.ghostInterest
	if g == nil {
		return ErrGhostInterestDisabled
	}
	p := s.entities[id]
	if p == nil {
		return entity.ErrNotFound
	}
	if p.prediction != nil && prediction.MovementVersion <= p.prediction.version {
		return ErrGhostPredictionStale
	}
	next := pathGhostInterest{version: prediction.MovementVersion}
	if active {
		if prediction.ExpiresAt <= s.now {
			return ErrInvalidGhostPrediction
		}
		release := 0
		if p.prediction != nil && p.prediction.event != 0 {
			release = 1
		} else if g.full() {
			return ErrGhostInterestCapacity
		}
		if err := g.expiry.Preflight(1, release); err != nil {
			return err
		}
		next.footprint = slices.Clone(prediction.Footprint)
		next.targets = forecastCells(s.topology.layout, next.footprint)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	g.cancelPrediction(p)
	if active {
		var err error
		next.event, err = g.expiry.Add(prediction.ExpiresAt, id)
		if err != nil {
			panic("ghost expiry queue diverged from successful preflight")
		}
		g.forecast++
	}
	p.prediction = &next
	s.refreshHauntsLocked(id, p, p.authority())
	return nil
}

func (g *ghostInterest) cancelPrediction(p *placement) {
	if p.prediction != nil && p.prediction.event != 0 {
		g.expiry.Cancel(p.prediction.event)
		g.forecast--
	}
}

func (s *Space) expireGhostPredictionsLocked() {
	g := s.ghostInterest
	for {
		expired, found := g.expiry.PopDue(s.now)
		if !found {
			return
		}
		p := s.entities[expired.Value]
		if p == nil || p.prediction == nil || p.prediction.event != expired.ID {
			panic("ghost expiry queue diverged from the active prediction")
		}
		*p.prediction = pathGhostInterest{version: p.prediction.version}
		g.forecast--
		s.refreshHauntsLocked(expired.Value, p, p.authority())
	}
}

func forecastCells(layout *partition.Fixed, footprint []foundation.Bounds) []foundation.CellID {
	if len(footprint) == 1 {
		return layout.Intersect(nil, footprint[0])
	}
	var scratch []foundation.CellID
	matches := make(map[foundation.CellID]struct{})
	for _, bounds := range footprint {
		scratch = layout.Intersect(scratch[:0], bounds)
		for _, id := range scratch {
			matches[id] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(matches))
}
