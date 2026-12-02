package slg

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/movement"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
)

const marchGroup = "slg.march"

type MarchStatus string

const (
	Idle     MarchStatus = "idle"
	Marching MarchStatus = "marching"
	Paused   MarchStatus = "paused"
	Stopped  MarchStatus = "stopped"
	Arrived  MarchStatus = "arrived"
)

type MarchRequest struct {
	ID        string              `json:"id"`
	Troop     foundation.EntityID `json:"troop"`
	Waypoints []foundation.Vec2   `json:"waypoints"`
	Speed     float64             `json:"speed"`
}

// RouteRequest names a goal for a server-planned march.
type RouteRequest struct {
	ID          string              `json:"id"`
	Troop       foundation.EntityID `json:"troop"`
	Destination foundation.Vec2     `json:"destination"`
	Speed       float64             `json:"speed"`
}

type StopRequest struct {
	ID    string              `json:"id"`
	Troop foundation.EntityID `json:"troop"`
}

type TroopState struct {
	ID             foundation.EntityID `json:"id"`
	Position       foundation.Vec2     `json:"position"`
	StoredPosition foundation.Vec2     `json:"stored_position"`
	Version        uint64              `json:"version"`
	ViewVersion    foundation.Version  `json:"view_version"`
	Status         MarchStatus         `json:"status"`
	ArrivalAt      time.Time           `json:"arrival_at"`
	Units          uint64              `json:"units"`
	Waypoints      []movement.Waypoint `json:"waypoints,omitempty"`
}

type marchState struct {
	Version      uint64              `json:"version"`
	Status       MarchStatus         `json:"status"`
	ArrivalAt    time.Time           `json:"arrival_at"`
	Waypoints    []movement.Waypoint `json:"waypoints,omitempty"`
	PausedPath   []movement.Waypoint `json:"paused_path,omitempty"`
	LastActionID string              `json:"last_action_id,omitempty"`
	LastDigest   string              `json:"last_digest,omitempty"`
}

func (g *Game) March(ctx context.Context, actor string, req MarchRequest) error {
	return g.setMarch(ctx, actor, req, false)
}

func (g *Game) Redirect(ctx context.Context, actor string, req MarchRequest) error {
	return g.setMarch(ctx, actor, req, true)
}

// MarchTo starts a new march using the configured server-side planner.
func (g *Game) MarchTo(ctx context.Context, actor string, req RouteRequest) error {
	return g.routedMarch(ctx, actor, req, false)
}

// RedirectTo replaces an in-flight march starting at its interpolated position.
func (g *Game) RedirectTo(ctx context.Context, actor string, req RouteRequest) error {
	return g.routedMarch(ctx, actor, req, true)
}

func (g *Game) setMarch(ctx context.Context, actor string, req MarchRequest, redirect bool) error {
	speed := g.marchSpeed(req.Speed)
	if !g.validMarchSpeed(speed) || !g.validWaypoints(req.Waypoints) {
		return profile.ErrInput
	}
	intent := struct {
		Redirect  bool
		Waypoints []foundation.Vec2
		Speed     float64
	}{redirect, req.Waypoints, speed}
	return g.prepareMarch(ctx, actor, req.Troop, req.ID, intent, speed, redirect,
		func(foundation.Vec2) ([]foundation.Vec2, error) {
			return req.Waypoints, nil
		})
}

func (g *Game) routedMarch(ctx context.Context, actor string, req RouteRequest, redirect bool) error {
	speed := g.marchSpeed(req.Speed)
	if g.config.Navigation == nil || !g.validMarchSpeed(speed) || !g.config.Bounds.Owns(req.Destination) {
		return profile.ErrInput
	}
	intent := struct {
		Redirect    bool
		Destination foundation.Vec2
		Speed       float64
	}{redirect, req.Destination, speed}
	return g.prepareMarch(ctx, actor, req.Troop, req.ID, intent, speed, redirect,
		func(start foundation.Vec2) ([]foundation.Vec2, error) {
			waypoints, err := g.config.Navigation.Route(ctx, start, req.Destination)
			if errors.Is(err, movement.ErrNoRoute) || errors.Is(err, movement.ErrNavigation) {
				return nil, errors.Join(profile.ErrInput, err)
			}
			if err != nil {
				return nil, err
			}
			if !g.validWaypoints(waypoints) || waypoints[len(waypoints)-1] != req.Destination {
				return nil, profile.ErrInput
			}
			return waypoints, nil
		})
}

func (g *Game) marchSpeed(speed float64) float64 {
	if speed == 0 {
		return g.config.MarchSpeed
	}
	return speed
}

func (g *Game) validMarchSpeed(speed float64) bool {
	return finitePositive(speed) && speed <= g.config.MaxMarchSpeed
}

func (g *Game) validWaypoints(waypoints []foundation.Vec2) bool {
	if len(waypoints) == 0 || len(waypoints) > simulation.MaxPlanTimers {
		return false
	}
	for _, point := range waypoints {
		if !g.config.Bounds.Owns(point) {
			return false
		}
	}
	return true
}

func (g *Game) prepareMarch(ctx context.Context, actor string, troop foundation.EntityID, operation string,
	intent any, speed float64, redirect bool, route func(foundation.Vec2) ([]foundation.Vec2, error),
) error {
	return g.editMarch(ctx, actor, troop, operation, intent, func(view entity.View, current marchState, id, digest string) (func(context.Context) error, error) {
		if redirect != (current.Status == Marching) {
			return nil, ErrMarch
		}
		units, err := parseUnits(view)
		if err != nil || units == 0 {
			return nil, errors.Join(profile.ErrDenied, err)
		}
		if current.Version == math.MaxUint64 {
			return nil, entity.ErrExhausted
		}

		now := g.config.Now().UTC()
		start := current.position(view.Position, now)
		waypoints, err := route(start)
		if err != nil {
			return nil, err
		}
		points := make([]foundation.Vec2, 1, len(waypoints)+1)
		points[0] = start
		points = append(points, waypoints...)
		trajectory, err := movement.Build(points, now, speed)
		if err != nil {
			return nil, errors.Join(profile.ErrInput, err)
		}
		return g.marchPlan(view, current.Version+1, trajectory, id, digest)
	})
}

func (g *Game) Stop(ctx context.Context, actor string, req StopRequest) error {
	return g.editMarch(ctx, actor, req.Troop, req.ID, "stop", func(view entity.View, current marchState, id, digest string) (func(context.Context) error, error) {
		if current.Status != Marching && current.Status != Paused {
			return nil, ErrMarch
		}
		if current.Version == math.MaxUint64 {
			return nil, entity.ErrExhausted
		}
		next := marchState{Version: current.Version + 1, Status: Stopped, LastActionID: id, LastDigest: digest}
		start := current.position(view.Position, g.config.Now().UTC())
		command, err := routeMove(view.ID, view.Version, start, next)
		if err != nil {
			return nil, err
		}
		plan := simulation.Plan{ID: id, Group: marchGroup, Command: command}
		return g.checkedPlan(plan)
	})
}

func (g *Game) editMarch(ctx context.Context, actor string, troop foundation.EntityID, operation string, intent any,
	prepare func(entity.View, marchState, string, string) (func(context.Context) error, error),
) error {
	return g.runOperation(ctx, actor, troop, operation, intent, func(id, digest string) (func(context.Context) error, error) {
		view, current, err := g.ownedTroop(ctx, actor, troop)
		if err != nil {
			return nil, err
		}
		if replay, err := matchedAction(current, id, digest); replay || err != nil {
			return nil, err
		}
		return prepare(view, current, id, digest)
	})
}

func (g *Game) marchPlan(view entity.View, version uint64, path movement.Trajectory, id, digest string) (func(context.Context) error, error) {
	points := path.Waypoints
	active := marchState{Version: version, Status: Marching, ArrivalAt: points[len(points)-1].At, Waypoints: points,
		LastActionID: id, LastDigest: digest}
	first, err := routeMove(view.ID, view.Version, points[0].Position, active)
	if err != nil {
		return nil, err
	}
	arrived := active
	arrived.Status = Arrived
	arrived.Waypoints = nil
	last, err := routeMove(view.ID, 0, points[len(points)-1].Position, arrived)
	if err != nil {
		return nil, err
	}
	timers := make([]simulation.TimedCommand, 0, len(points)-1)
	for i, point := range points[1:] {
		command := entity.Command{Target: view.ID, Kind: entity.Move, Vector: point.Position}
		if i == len(points)-2 {
			command = last
		}
		timers = append(timers, simulation.TimedCommand{At: point.At, Command: command})
	}
	return g.checkedPlan(simulation.Plan{ID: id, Group: marchGroup, Command: first, Timers: timers})
}

func (g *Game) checkedPlan(plan simulation.Plan) (func(context.Context) error, error) {
	if err := plan.Validate(); err != nil {
		return nil, errors.Join(profile.ErrInput, err)
	}
	return func(ctx context.Context) error { return g.runtime.SubmitPlan(ctx, plan) }, nil
}

func (g *Game) Troop(ctx context.Context, actor string, id foundation.EntityID) (TroopState, error) {
	view, route, err := g.ownedTroop(ctx, actor, id)
	if err != nil {
		return TroopState{}, err
	}
	units, err := parseUnits(view)
	if err != nil {
		return TroopState{}, err
	}
	return TroopState{
		ID: id, Position: route.position(view.Position, g.config.Now().UTC()), StoredPosition: view.Position,
		Version: route.Version, ViewVersion: view.Version, Status: route.Status, ArrivalAt: route.ArrivalAt,
		Units: units, Waypoints: route.Waypoints,
	}, nil
}

func (g *Game) ownedTroop(ctx context.Context, actor string, id foundation.EntityID) (entity.View, marchState, error) {
	if !validIdentity(actor) || id == 0 {
		return entity.View{}, marchState{}, profile.ErrInput
	}
	view, route, err := g.readTroop(ctx, id)
	if err != nil {
		return entity.View{}, marchState{}, err
	}
	if string(view.Components[OwnerKey]) != actor {
		return entity.View{}, marchState{}, profile.ErrDenied
	}
	return view, route, nil
}

func (g *Game) readTroop(ctx context.Context, id foundation.EntityID) (entity.View, marchState, error) {
	view, err := g.runtime.View(ctx, id)
	if err != nil {
		return entity.View{}, marchState{}, err
	}
	return g.troopViewRoute(view, id)
}

func (g *Game) troopViewRoute(view entity.View, id foundation.EntityID) (entity.View, marchState, error) {
	if view.ID != id || view.Kind != KindTroop || view.Version == 0 || !g.config.Bounds.Owns(view.Position) {
		return entity.View{}, marchState{}, profile.ErrDenied
	}
	route, err := decodeRoute(view)
	return view, route, err
}

func (r marchState) position(stored foundation.Vec2, now time.Time) foundation.Vec2 {
	if r.Status == Marching {
		path := movement.Trajectory{Waypoints: r.Waypoints}
		if p, ok := path.PositionAt(now); ok {
			return p
		}
	}
	return stored
}

func matchedAction(current marchState, id, digest string) (bool, error) {
	if current.LastActionID != id {
		return false, nil
	}
	if current.LastDigest != digest {
		return false, profile.ErrConflict
	}
	return true, nil
}

func decodeRoute(view entity.View) (marchState, error) {
	var route marchState
	if err := json.Unmarshal(view.Components[RouteKey], &route); err != nil {
		return marchState{}, ErrState
	}
	if len(route.PausedPath) > 0 && route.Status != Stopped {
		return marchState{}, ErrState
	}
	switch route.Status {
	case Idle:
		if route.Version == 0 && len(route.Waypoints) == 0 && route.ArrivalAt.IsZero() {
			return route, nil
		}
	case Stopped:
		if route.Version > 0 && len(route.Waypoints) == 0 && route.ArrivalAt.IsZero() {
			if len(route.PausedPath) != 0 {
				if !validRouteWaypoints(route.PausedPath) || route.PausedPath[0].Position != view.Position {
					return marchState{}, ErrState
				}
				route.Status, route.Waypoints = Paused, route.PausedPath
			}
			return route, nil
		}
	case Marching:
		if route.Version > 0 && validRouteWaypoints(route.Waypoints) && route.ArrivalAt.Equal(route.Waypoints[len(route.Waypoints)-1].At) {
			return route, nil
		}
	case Arrived:
		if route.Version > 0 && len(route.Waypoints) == 0 && !route.ArrivalAt.IsZero() {
			return route, nil
		}
	}
	return marchState{}, ErrState
}

func validRouteWaypoints(points []movement.Waypoint) bool {
	return len(points) >= 2 && len(points) <= simulation.MaxPlanTimers+1 && (movement.Trajectory{Waypoints: points}).Valid()
}

func routeComponent(route marchState) (entity.Component, error) {
	data, err := json.Marshal(route)
	if err != nil || len(data) > entity.MaxComponentBytes {
		return entity.Component{}, errors.Join(profile.ErrInput, err)
	}
	return public(data), nil
}

func routeMove(id foundation.EntityID, version foundation.Version, position foundation.Vec2, route marchState) (entity.Command, error) {
	component, err := routeComponent(route)
	if err != nil {
		return entity.Command{}, err
	}
	return entity.Command{Target: id, Kind: entity.MoveAndSetComponent, Key: RouteKey,
		Component: component, Vector: position, ExpectedViewVersion: version}, nil
}
