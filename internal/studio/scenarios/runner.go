// Package scenarios runs isolated worlds through the normal gameplay profiles.
package scenarios

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"strconv"
	"sync"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/movement"
	"distributed_world_engine/engine/profile"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/profiles/slg"
)

type Definition struct {
	ID           string   `json:"id"`
	Name         string   `json:"name"`
	Description  string   `json:"description"`
	Mode         string   `json:"mode"`
	Requires     []string `json:"requires"`
	Instructions string   `json:"instructions"`
	Expected     string   `json:"expected"`
}

func Definitions() []Definition {
	return []Definition{
		{"mmo-seamless", "Seamless World", "MMO movement, player AOI and Cell authority.", "sandbox",
			[]string{"authority", "player-aoi", "ghosts"},
			"Move east across X = 0. Inspect the player and compare the player view and observer timeline.",
			"The same entity crosses into East, its authority changes, and its Epoch advances."},
		{"slg-march", "Living Strategy World", "SLG marching through a server-planned route.", "sandbox",
			[]string{"authority", "routes", "scheduled.commands"},
			"Set an eastward target. Change speed, pause, resume or redirect the troop during the march.",
			"Server-projected position advances during the march. The committed anchor changes at planner waypoints."},
		{"slg-sticky", "Spatial vs Authority", "SLG march with the engine's sticky ownership policy.", "sandbox",
			[]string{"authority", "routes", "scheduled.commands"},
			"March east and compare Spatial Cell with Authority Cell after crossing.",
			"The troop enters East while authority remains in West with the original Epoch."},
	}
}

type State struct {
	Definition Definition          `json:"definition"`
	InstanceID string              `json:"instanceId"`
	Actor      foundation.EntityID `json:"actor,string"`
	Target     foundation.EntityID `json:"target,string,omitempty"`
	Commands   []string            `json:"commands"`
}

type Command struct {
	InstanceID string              `json:"instanceId"`
	ID         string              `json:"id"`
	Action     string              `json:"action"`
	Vector     foundation.Vec2     `json:"vector"`
	Target     foundation.EntityID `json:"target,string,omitempty"`
	Speed      float64             `json:"speed,omitempty"`
}

type Result struct {
	CommandID  string    `json:"commandId"`
	InstanceID string    `json:"instanceId"`
	Action     string    `json:"action"`
	Accepted   bool      `json:"accepted"`
	At         time.Time `json:"at"`
	Message    string    `json:"message,omitempty"`
}

type Troop struct {
	Position       foundation.Vec2     `json:"position"`
	StoredPosition foundation.Vec2     `json:"storedPosition"`
	Status         slg.MarchStatus     `json:"status"`
	ArrivalAt      time.Time           `json:"arrivalAt"`
	Waypoints      []movement.Waypoint `json:"waypoints"`
}

type PlayerEntity struct {
	ID       foundation.EntityID `json:"id,string"`
	Kind     string              `json:"kind"`
	Position foundation.Vec2     `json:"position"`
	Version  foundation.Version  `json:"version,string"`
}

type PlayerView struct {
	Actor     foundation.EntityID `json:"actor,string"`
	Radius    float64             `json:"radius"`
	Visible   []PlayerEntity      `json:"visible"`
	Entered   []string            `json:"entered"`
	Left      []string            `json:"left"`
	Sequence  uint64              `json:"sequence,string"`
	SampledAt time.Time           `json:"sampledAt"`
}

type run struct {
	State
	v1.Backend
	mmo           *mmo.Game
	slg           *slg.Game
	radius        float64
	visible       map[foundation.EntityID]struct{}
	aoiSequence   uint64
	spaceID       foundation.SpaceID
	timers        *timerEvents
	timerSequence uint64
	cancel        context.CancelFunc
	done          chan struct{}
}

type Runner struct {
	root    context.Context
	mu      sync.Mutex
	current *run
}

func New(root context.Context) *Runner { return &Runner{root: root} }

func (r *Runner) Active() (State, v1.Backend) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.current == nil {
		return State{}, nil
	}
	return r.current.State, r.current.Backend
}

// Load starts a new world with independent IDs, receipts, and a fresh lifetime.
// Initialization finishes successfully before any existing scenario is replaced.
func (r *Runner) Load(ctx context.Context, id string) (State, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.root.Err(); err != nil {
		return State{}, err
	}
	for _, def := range Definitions() {
		if def.ID != id {
			continue
		}
		next, err := build(ctx, r.root, def)
		if err != nil {
			return State{}, err
		}
		r.stopLocked()
		r.current = next
		slog.Info("studio scenario loaded", "scenario", id, "instance", next.InstanceID)
		return next.State, nil
	}
	return State{}, v1.ErrNotFound
}

func (r *Runner) Stop() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stopLocked()
}

func (r *Runner) stopLocked() {
	if current := r.current; current != nil {
		r.current = nil
		current.cancel()
		<-current.done
		slog.Info("studio scenario stopped", "instance", current.InstanceID)
	}
}

func (r *Runner) Command(ctx context.Context, c Command) (Result, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.current
	if s == nil {
		return Result{}, v1.ErrUnsupported
	}
	if _, err := r.findLocked(c.InstanceID); err != nil {
		return Result{}, err
	}
	if c.ID == "" || len(c.ID) > 128 {
		return Result{}, v1.ErrBadQuery
	}
	err := s.apply(ctx, c)
	if errors.Is(err, v1.ErrUnsupported) {
		return Result{}, err
	}
	result := Result{CommandID: c.ID, InstanceID: s.InstanceID, Action: c.Action, Accepted: err == nil, At: time.Now().UTC()}
	if err != nil {
		result.Message = err.Error()
	}
	slog.Info("studio scenario command", "instance", result.InstanceID, "action", result.Action,
		"command_id", result.CommandID, "accepted", result.Accepted, "error", err)
	return result, nil
}

func (s *run) apply(ctx context.Context, c Command) error {
	if s.mmo != nil {
		switch c.Action {
		case "move":
			return s.mmo.Input(ctx, s.Actor, profile.InputRequest{ID: c.ID, Velocity: c.Vector})
		case "strike":
			return s.mmo.Strike(ctx, s.Actor, profile.StrikeRequest{ID: c.ID, Target: s.Target})
		}
		return v1.ErrUnsupported
	}
	route := slg.RouteRequest{ID: c.ID, Troop: s.Actor, Destination: c.Vector, Speed: c.Speed}
	control := slg.MarchControlRequest{ID: c.ID, Troop: s.Actor}
	const actor = "studio-team"
	switch c.Action {
	case "march":
		return s.slg.MarchTo(ctx, actor, route)
	case "redirect":
		return s.slg.RedirectTo(ctx, actor, route)
	case "pause":
		return s.slg.Pause(ctx, actor, control)
	case "resume":
		return s.slg.Resume(ctx, actor, control)
	case "speed":
		return s.slg.ChangeSpeed(ctx, actor, slg.MarchSpeedRequest{ID: c.ID, Troop: s.Actor, Speed: c.Speed})
	}
	return v1.ErrUnsupported
}

func (r *Runner) findLocked(instance string) (*run, error) {
	if r.current == nil || r.current.InstanceID != instance {
		return nil, v1.ErrNotFound
	}
	select {
	case <-r.current.done:
		return nil, v1.ErrUnavailable
	default:
		return r.current, nil
	}
}

func (r *Runner) PlayerView(ctx context.Context, instance string) (PlayerView, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, err := r.findLocked(instance)
	if err != nil {
		return PlayerView{}, err
	}
	if s.mmo == nil {
		return PlayerView{}, v1.ErrUnsupported
	}
	visible, err := s.mmo.Observe(ctx, s.Actor, s.visible)
	if err != nil {
		if errors.Is(err, entity.ErrNotFound) {
			return PlayerView{}, v1.ErrNotFound
		}
		return PlayerView{}, err
	}
	s.aoiSequence++
	out := PlayerView{Actor: s.Actor, Radius: s.radius, Visible: make([]PlayerEntity, 0, len(visible)),
		Entered: []string{}, Left: []string{}, Sequence: s.aoiSequence, SampledAt: time.Now().UTC()}
	current := make(map[foundation.EntityID]struct{}, len(visible))
	for _, e := range visible {
		out.Visible = append(out.Visible, PlayerEntity{ID: e.ID, Kind: e.Kind, Position: e.Position, Version: e.Version})
		if _, wasVisible := s.visible[e.ID]; !wasVisible {
			out.Entered = append(out.Entered, strconv.FormatUint(uint64(e.ID), 10))
		}
		current[e.ID] = struct{}{}
	}
	for id := range s.visible {
		if _, visible := current[id]; !visible {
			out.Left = append(out.Left, strconv.FormatUint(uint64(id), 10))
		}
	}
	sort.Strings(out.Left)
	s.visible = current
	return out, nil
}

func (r *Runner) Troop(ctx context.Context, instance string) (Troop, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, err := r.findLocked(instance)
	if err != nil {
		return Troop{}, err
	}
	if s.slg == nil {
		return Troop{}, v1.ErrUnsupported
	}
	t, err := s.slg.Troop(ctx, "studio-team", s.Actor)
	if err != nil {
		return Troop{}, err
	}
	return Troop{Position: t.Position, StoredPosition: t.StoredPosition, Status: t.Status, ArrivalAt: t.ArrivalAt, Waypoints: t.Waypoints}, nil
}
