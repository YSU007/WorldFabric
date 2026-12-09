// Package standard runs isolated worlds through the standard gameplay profiles.
package standard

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
	"distributed_world_engine/engine/world"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/profiles/slg"
	"distributed_world_engine/scenario"
)

const (
	slgActor                = "studio-team"
	largeCoordinateScenario = "mmo-large-coordinate"
)

type Definition struct {
	scenario.Definition
	RequiredResources ProjectResources `json:"requiredResources,omitzero"`
	Mode              string           `json:"mode"`
	Instructions      string           `json:"instructions"`
	Expected          string           `json:"expected"`
}

func Definitions() []Definition {
	metadata := func(id, name, description, profile string, requires ...string) scenario.Definition {
		return scenario.Definition{SchemaVersion: scenario.Version, ID: id, Name: name,
			Description: description, Tags: []string{profile}, RuntimeMode: "in-process", Profile: profile,
			Requires: requires, Timeout: 10 * time.Second}
	}
	return []Definition{
		{
			Definition:   metadata("mmo-seamless", "Seamless World", "MMO movement, player AOI and Cell authority.", "mmo", "authority", "player-aoi", "ghosts", "native-events"),
			Mode:         "sandbox",
			Instructions: "Move east across X = 0. Compare the player AOI, native ghost events and the entity’s Ghost replicas.",
			Expected:     "The same entity crosses into East, its authority changes, and its Epoch advances.",
		},
		{
			Definition:   metadata("mmo-aoi-ghost", "AOI and Ghost", "Player visibility and boundary Ghost replicas.", "mmo", "player-aoi", "ghosts", "native-events"),
			Mode:         "sandbox",
			Instructions: "Move east across the Cell boundary in Player AOI. Return to Admin to inspect the actor and the native Ghost event.",
			Expected:     "The player projection reports entering and leaving entities. The boundary replica retains the logical entity ID.",
		},
		{
			Definition:   metadata(largeCoordinateScenario, "Large Coordinate World", "A sparse world for precise spatial navigation and Observer experiments.", "mmo", "authority", "player-aoi", "ghosts", "native-events", "spatial-tiles"),
			Mode:         "sandbox",
			Instructions: "Fit the world, zoom near the center and edit a Debug Observer. Use the entity positions to compare the enter and exit boundaries.",
			Expected:     "The map stays aligned with Runtime coordinates at the large offset, and Observer membership changes only after applying a configuration.",
		},
		{
			Definition:   metadata("slg-march", "Living Strategy World", "SLG marching through a server-planned route.", "slg", "authority", "routes", "scheduled.commands", "native-events"),
			Mode:         "sandbox",
			Instructions: "Set an eastward target. Change speed, pause, resume or redirect the troop during the march.",
			Expected:     "Server-projected position advances during the march. The committed anchor changes at planner waypoints.",
		},
		{
			Definition:   metadata(idempotentCommandScenario, "Idempotent Command", "MMO command retry and single application of target damage.", "mmo", "entity", "native-events"),
			Mode:         "sandbox",
			Instructions: "Strike the guard, then use Retry same ID. Inspect the guard's public health and the native guard command commit in Timeline.",
			Expected:     "Both attempts succeed. Health and state version change once.",
		},
		{
			Definition:   metadata("slg-sticky", "Spatial vs Authority", "SLG march with the engine's sticky ownership policy.", "slg", "authority", "routes", "scheduled.commands", "native-events"),
			Mode:         "sandbox",
			Instructions: "March east and compare Spatial Cell with Authority Cell after crossing.",
			Expected:     "The troop enters East while authority remains in West with the original Epoch.",
		},
	}
}

type State struct {
	Definition        Definition          `json:"definition"`
	InstanceID        string              `json:"instanceId"`
	Actor             foundation.EntityID `json:"actor,string"`
	Target            foundation.EntityID `json:"target,string,omitempty"`
	Commands          []string            `json:"commands"`
	PlayerPerspective string              `json:"playerPerspective,omitempty"`
}

type Command struct {
	InstanceID    string              `json:"instanceId"`
	ID            string              `json:"id"`
	Action        string              `json:"action"`
	Vector        foundation.Vec2     `json:"vector"`
	Target        foundation.EntityID `json:"target,string,omitempty"`
	Speed         float64             `json:"speed,omitempty"`
	InputLease    string              `json:"inputLease,omitempty"`
	InputSequence uint32              `json:"inputSequence,omitempty"`
}

type Result struct {
	CommandID  string    `json:"commandId"`
	InstanceID string    `json:"instanceId"`
	Action     string    `json:"action"`
	Accepted   bool      `json:"accepted"`
	At         time.Time `json:"at"`
	Message    string    `json:"message,omitempty"`
	InputLease string    `json:"inputLease,omitempty"`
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
	Actor             foundation.EntityID                `json:"actor,string"`
	Radius            float64                            `json:"radius"`
	Bounds            *foundation.Bounds                 `json:"bounds,omitempty"`
	Visible           []PlayerEntity                     `json:"visible"`
	Entered           []string                           `json:"entered"`
	Left              []string                           `json:"left"`
	Resync            bool                               `json:"resync,omitempty"`
	Sequence          uint64                             `json:"sequence,string"`
	SampledAt         time.Time                          `json:"sampledAt"`
	AOI               *profile.PlayerAOIConfiguration    `json:"aoi,omitempty"`
	Geometry          *profile.PlayerObservationGeometry `json:"geometry,omitempty"`
	CaptureDurationNS uint64                             `json:"captureDurationNs,string,omitempty"`
}

type run struct {
	State
	v1.Backend
	mmo           *mmo.Game
	keyboard      *keyboardMovement
	slg           *slg.Game
	slgCamera     *slg.TroopCameraObserver
	playerAOI     *mmo.PlayerObservation
	space         *world.Space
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
	return r.load(ctx, id, projectSetup{})
}

func (r *Runner) load(ctx context.Context, id string, setup projectSetup) (State, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.root.Err(); err != nil {
		return State{}, err
	}
	for _, def := range Definitions() {
		if def.ID != id {
			continue
		}
		next, err := build(ctx, r.root, def, setup)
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
		current.clearKeyboard()
		if current.playerAOI != nil {
			current.playerAOI.Close()
		}
		if current.slgCamera != nil {
			current.slgCamera.Close()
		}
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
	var lease string
	var err error
	switch c.Action {
	case "keyboard-enter", "keyboard-move", "keyboard-leave":
		lease, err = r.keyboardCommand(ctx, s, c)
	default:
		if c.Action == "move" && s.keyboard != nil {
			return Result{}, v1.ErrConflict
		}
		err = s.apply(ctx, c)
	}
	if errors.Is(err, v1.ErrUnsupported) || errors.Is(err, v1.ErrBadQuery) || errors.Is(err, v1.ErrConflict) {
		return Result{}, err
	}
	result := Result{CommandID: c.ID, InstanceID: s.InstanceID, Action: c.Action, Accepted: err == nil, At: time.Now().UTC(), InputLease: lease}
	if err != nil {
		result.Message = err.Error()
	}
	if c.Action != "keyboard-move" || err != nil {
		slog.Info("studio scenario command", "instance", result.InstanceID, "action", result.Action,
			"command_id", result.CommandID, "accepted", result.Accepted, "error", err)
	}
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
	switch c.Action {
	case "march":
		return s.slg.MarchTo(ctx, slgActor, route)
	case "redirect":
		return s.slg.RedirectTo(ctx, slgActor, route)
	case "pause":
		return s.slg.Pause(ctx, slgActor, control)
	case "resume":
		return s.slg.Resume(ctx, slgActor, control)
	case "speed":
		return s.slg.ChangeSpeed(ctx, slgActor, slg.MarchSpeedRequest{ID: c.ID, Troop: s.Actor, Speed: c.Speed})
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
	if s.slgCamera != nil {
		frame, err := s.slgCamera.Capture(ctx)
		if err != nil {
			return PlayerView{}, err
		}
		out := projectPlayerView(s.Actor, frame.Entities)
		out.Bounds, out.Sequence, out.SampledAt = &frame.Bounds, frame.Sequence, frame.SampledAt
		for _, id := range frame.Entered {
			out.Entered = append(out.Entered, strconv.FormatUint(uint64(id), 10))
		}
		for _, id := range frame.Left {
			out.Left = append(out.Left, strconv.FormatUint(uint64(id), 10))
		}
		return out, nil
	}
	if s.playerAOI == nil {
		return PlayerView{}, v1.ErrUnsupported
	}
	frame, err := s.playerAOI.Capture(ctx)
	if err != nil {
		if errors.Is(err, entity.ErrNotFound) {
			return PlayerView{}, v1.ErrNotFound
		}
		return PlayerView{}, err
	}
	return ProjectMMOPlayerFrame(s.Actor, frame), nil
}

// ProjectMMOPlayerFrame applies the Studio wire format to an actual Profile
// frame. It never queries the Runtime and is reusable for hosted worlds.
func ProjectMMOPlayerFrame(actor foundation.EntityID, frame mmo.PlayerObservationFrame) PlayerView {
	out := projectPlayerView(actor, frame.Visible)
	out.Resync = frame.Reset
	out.Radius, out.Sequence, out.SampledAt, out.AOI = frame.Configuration.Effective.Radius, frame.Sequence, frame.SampledAt, &frame.Configuration
	out.CaptureDurationNS, out.Geometry = uint64(frame.Duration), &frame.Geometry
	if !frame.Reset {
		for _, id := range frame.Entered {
			out.Entered = append(out.Entered, strconv.FormatUint(uint64(id), 10))
		}
		for _, id := range frame.Left {
			out.Left = append(out.Left, strconv.FormatUint(uint64(id), 10))
		}
	}
	sort.Strings(out.Left)
	return out
}

func projectPlayerView(actor foundation.EntityID, entities []entity.View) PlayerView {
	out := PlayerView{Actor: actor, Visible: make([]PlayerEntity, 0, len(entities)), Entered: []string{}, Left: []string{}}
	for _, e := range entities {
		out.Visible = append(out.Visible, PlayerEntity{ID: e.ID, Kind: e.Kind, Position: e.Position, Version: e.Version})
	}
	return out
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
	t, err := s.slg.Troop(ctx, slgActor, s.Actor)
	if err != nil {
		return Troop{}, err
	}
	return Troop{Position: t.Position, StoredPosition: t.StoredPosition, Status: t.Status, ArrivalAt: t.ArrivalAt, Waypoints: t.Waypoints}, nil
}
