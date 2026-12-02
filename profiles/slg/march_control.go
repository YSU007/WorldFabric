package slg

import (
	"context"
	"errors"
	"math"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/movement"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
)

type MarchControlRequest struct {
	ID    string              `json:"id"`
	Troop foundation.EntityID `json:"troop"`
}

type MarchSpeedRequest struct {
	ID    string              `json:"id"`
	Troop foundation.EntityID `json:"troop"`
	Speed float64             `json:"speed"`
}

// Pause stores the remaining timed route and removes its scheduled events.
func (g *Game) Pause(ctx context.Context, actor string, req MarchControlRequest) error {
	return g.editMarch(ctx, actor, req.Troop, req.ID, "pause", func(view entity.View, current marchState, id, digest string) (func(context.Context) error, error) {
		if current.Status != Marching {
			return nil, ErrMarch
		}
		if current.Version == math.MaxUint64 {
			return nil, entity.ErrExhausted
		}
		remaining, err := current.remainingMarch(g.config.Now().UTC())
		if err != nil {
			return nil, err
		}
		// Earlier profile readers continue to see the frozen position as stopped.
		next := marchState{Version: current.Version + 1, Status: Stopped, PausedPath: remaining,
			LastActionID: id, LastDigest: digest}
		command, err := routeMove(view.ID, view.Version, remaining[0].Position, next)
		if err != nil {
			return nil, err
		}
		return g.checkedPlan(simulation.Plan{ID: id, Group: marchGroup, Command: command})
	})
}

// Resume shifts the paused route to now, preserving each remaining duration.
func (g *Game) Resume(ctx context.Context, actor string, req MarchControlRequest) error {
	return g.replanMarch(ctx, actor, req.Troop, req.ID, "resume", Paused,
		func(current marchState, now time.Time) (movement.Trajectory, error) {
			points := make([]movement.Waypoint, len(current.Waypoints))
			pausedAt := current.Waypoints[0].At
			for i, point := range current.Waypoints {
				points[i] = movement.Waypoint{At: now.Add(point.At.Sub(pausedAt)), Position: point.Position}
			}
			return movement.Trajectory{Waypoints: points}, nil
		})
}

// ChangeSpeed rebuilds a running march's remaining route at the given speed.
func (g *Game) ChangeSpeed(ctx context.Context, actor string, req MarchSpeedRequest) error {
	if !g.validMarchSpeed(req.Speed) {
		return profile.ErrInput
	}
	intent := struct {
		Kind  string
		Speed float64
	}{"change-speed", req.Speed}
	return g.replanMarch(ctx, actor, req.Troop, req.ID, intent, Marching,
		func(current marchState, now time.Time) (movement.Trajectory, error) {
			remaining, err := current.remainingMarch(now)
			if err != nil {
				return movement.Trajectory{}, err
			}
			positions := make([]foundation.Vec2, 0, len(remaining))
			positions = append(positions, remaining[0].Position)
			for _, point := range remaining[1:] {
				// Interpolation can round to the following point just before its
				// deadline. The physical segment has no distance left in that case.
				if point.Position != positions[len(positions)-1] {
					positions = append(positions, point.Position)
				}
			}
			if len(positions) < 2 {
				return movement.Trajectory{}, ErrMarch
			}
			path, err := movement.Build(positions, remaining[0].At, req.Speed)
			if err != nil {
				return movement.Trajectory{}, errors.Join(profile.ErrInput, err)
			}
			return path, nil
		})
}

func (g *Game) replanMarch(ctx context.Context, actor string, troop foundation.EntityID, operation string,
	intent any, status MarchStatus, route func(marchState, time.Time) (movement.Trajectory, error),
) error {
	return g.editMarch(ctx, actor, troop, operation, intent, func(view entity.View, current marchState, id, digest string) (func(context.Context) error, error) {
		if current.Status != status {
			return nil, ErrMarch
		}
		units, err := parseUnits(view)
		if err != nil || units == 0 {
			return nil, errors.Join(profile.ErrDenied, err)
		}
		if current.Version == math.MaxUint64 {
			return nil, entity.ErrExhausted
		}
		path, err := route(current, g.config.Now().UTC())
		if err != nil {
			return nil, err
		}
		return g.marchPlan(view, current.Version+1, path, id, digest)
	})
}

func (r marchState) remainingMarch(now time.Time) ([]movement.Waypoint, error) {
	if !now.Before(r.ArrivalAt) {
		return nil, ErrMarch
	}
	first := r.Waypoints[0]
	if first.At.After(now) {
		now = first.At
	}
	remaining := make([]movement.Waypoint, 1, len(r.Waypoints))
	remaining[0] = movement.Waypoint{At: now, Position: r.position(first.Position, now)}
	for _, point := range r.Waypoints[1:] {
		if point.At.After(now) {
			remaining = append(remaining, point)
		}
	}
	return remaining, nil
}
