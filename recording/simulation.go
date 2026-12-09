package recording

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"runtime/debug"
	"slices"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/runtimeevents"
)

const (
	SimulationType      = "deterministic-simulation"
	SimulationVersion   = "v1"
	FixedLocalRuntime   = "fixed-tick-local"
	SimulationPreset    = "cross-cell-timers"
	simulationTick      = 50 * time.Millisecond
	simulationActorKind = "replay-actor"
)

type SimulationPlan struct {
	ScenarioID string            `json:"scenarioId"`
	Seed       int64             `json:"seed,string"`
	Initial    []foundation.Vec2 `json:"initial"`
	Inputs     []SimulationInput `json:"inputs"`
}

type SimulationInput struct {
	Kind       string              `json:"kind"`
	EntityID   foundation.EntityID `json:"entityId,string,omitempty"`
	Position   *foundation.Vec2    `json:"position,omitempty"`
	DeadlineNS foundation.SimTime  `json:"deadlineNs,string,omitempty"`
	Value      string              `json:"value,omitempty"`
}

type SimulationEvent struct {
	Type     string              `json:"type"`
	Sequence uint64              `json:"sequence,string"`
	EntityID foundation.EntityID `json:"entityId,string,omitempty"`
	Cell     foundation.CellID   `json:"cell,omitempty"`
	Epoch    foundation.Epoch    `json:"epoch,string,omitempty"`
	Tick     foundation.TickID   `json:"tick,string"`
	TimeNS   foundation.SimTime  `json:"timeNs,string"`
	TimerID  string              `json:"timerId,omitempty"`
	Outcome  string              `json:"outcome,omitempty"`
}

type SimulationCheckpoint struct {
	Digest string            `json:"digest"`
	Events []SimulationEvent `json:"events"`
}

type SimulationArchive struct {
	Type            string                 `json:"type"`
	Version         string                 `json:"version"`
	Runtime         string                 `json:"runtime"`
	RuntimeRevision string                 `json:"runtimeRevision,omitempty"`
	Profile         string                 `json:"profile"`
	ProfileVersion  string                 `json:"profileVersion"`
	TickNS          int64                  `json:"tickNs,string"`
	Plan            SimulationPlan         `json:"plan"`
	InitialState    SimulationState        `json:"initialState"`
	Initial         SimulationCheckpoint   `json:"initialCheckpoint"`
	Steps           []SimulationCheckpoint `json:"steps"`
}

type SimulationState struct {
	Tick     foundation.TickID  `json:"tick,string"`
	TimeNS   foundation.SimTime `json:"timeNs,string"`
	Entities []SimulationEntity `json:"entities"`
}

type SimulationEntity struct {
	ID            foundation.EntityID `json:"id,string"`
	Kind          string              `json:"kind"`
	Position      foundation.Vec2     `json:"position"`
	Velocity      foundation.Vec2     `json:"velocity"`
	Version       foundation.Version  `json:"version,string"`
	ViewVersion   foundation.Version  `json:"viewVersion,string"`
	AuthorityCell foundation.CellID   `json:"authorityCell"`
	SpatialCell   foundation.CellID   `json:"spatialCell"`
	Epoch         foundation.Epoch    `json:"epoch,string"`
	Components    map[string][]byte   `json:"components,omitempty"`
	Timers        []SimulationTimer   `json:"timers"`
}

type SimulationTimer struct {
	ID         uint64             `json:"id,string"`
	DeadlineNS foundation.SimTime `json:"deadlineNs,string"`
	Group      string             `json:"group,omitempty"`
}

type Divergence struct {
	Step     int                  `json:"step"`
	Reason   string               `json:"reason"`
	Expected SimulationCheckpoint `json:"expected"`
	Actual   SimulationCheckpoint `json:"actual"`
}

type SimulationResult struct {
	Matched          bool        `json:"matched"`
	ExecutedSteps    int         `json:"executedSteps"`
	RecordedRevision string      `json:"recordedRevision,omitempty"`
	RuntimeRevision  string      `json:"runtimeRevision,omitempty"`
	FinalDigest      string      `json:"finalDigest"`
	Divergence       *Divergence `json:"divergence,omitempty"`
}

type InputExecutionResult struct {
	Mode          string `json:"mode"`
	Runtime       string `json:"runtime"`
	ExecutedSteps int    `json:"executedSteps"`
	FinalDigest   string `json:"finalDigest"`
}

// ExecuteSimulationInputs runs the bounded plan in a fresh fixed-tick Runtime.
func ExecuteSimulationInputs(ctx context.Context, plan SimulationPlan) (InputExecutionResult, error) {
	actual, err := RecordSimulation(ctx, plan)
	if err != nil {
		return InputExecutionResult{}, err
	}
	return InputExecutionResult{
		Mode: "input-reexecution", Runtime: actual.Runtime, ExecutedSteps: len(actual.Steps),
		FinalDigest: actual.Steps[len(actual.Steps)-1].Digest,
	}, nil
}

func PlanCrossing(seed int64) SimulationPlan {
	random := rand.New(rand.NewSource(seed))
	destination := foundation.Vec2{X: 8, Y: 0}
	return SimulationPlan{
		ScenarioID: SimulationPreset, Seed: seed,
		Initial: []foundation.Vec2{{X: -8 + random.Float64(), Y: random.Float64()}},
		Inputs: []SimulationInput{
			{Kind: "schedule-component", EntityID: 1, DeadlineNS: foundation.SimTime(2 * simulationTick), Value: "ready"},
			{Kind: "schedule-component", EntityID: 1, DeadlineNS: foundation.SimTime(2 * simulationTick), Value: "complete"},
			{Kind: "move", EntityID: 1, Position: &destination},
			{Kind: "tick"}, {Kind: "tick"}, {Kind: "tick"},
		},
	}
}

func cloneSimulationPlan(plan SimulationPlan) SimulationPlan {
	plan.Initial, plan.Inputs = slices.Clone(plan.Initial), slices.Clone(plan.Inputs)
	for index, input := range plan.Inputs {
		if input.Position != nil {
			position := *input.Position
			plan.Inputs[index].Position = &position
		}
	}
	return plan
}

const MaxSimulationArchive = 1 << 20

// ReadSimulationPlan reads a bounded, strictly typed input plan for the fixed-tick Runtime.
func ReadSimulationPlan(reader io.Reader) (SimulationPlan, error) {
	raw, err := io.ReadAll(io.LimitReader(reader, MaxSimulationArchive+1))
	if err != nil {
		return SimulationPlan{}, err
	}
	if len(raw) > MaxSimulationArchive {
		return SimulationPlan{}, errors.New("simulation plan exceeds the size limit")
	}
	var plan *SimulationPlan
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&plan); err != nil {
		return SimulationPlan{}, err
	}
	if err := decoder.Decode(new(json.RawMessage)); plan == nil || !errors.Is(err, io.EOF) {
		return SimulationPlan{}, errors.New("simulation plan must contain one JSON object")
	}
	return *plan, nil
}

func ReadSimulation(reader io.Reader) (SimulationArchive, error) {
	raw, err := io.ReadAll(io.LimitReader(reader, MaxSimulationArchive+1))
	if err != nil {
		return SimulationArchive{}, err
	}
	if len(raw) > MaxSimulationArchive {
		return SimulationArchive{}, errors.New("simulation archive exceeds the size limit")
	}
	var archive SimulationArchive
	if err := json.Unmarshal(raw, &archive); err != nil {
		return SimulationArchive{}, err
	}
	if archive.Type != SimulationType || archive.Version != SimulationVersion || len(archive.Steps) > 256 ||
		len(archive.Plan.Initial) > 16 || len(archive.Plan.Inputs) > 256 {
		return SimulationArchive{}, errors.New("unsupported simulation archive")
	}
	return archive, nil
}

func RecordSimulation(ctx context.Context, plan SimulationPlan) (SimulationArchive, error) {
	archive := SimulationArchive{
		Type: SimulationType, Version: SimulationVersion, Runtime: FixedLocalRuntime, TickNS: int64(simulationTick),
		RuntimeRevision: runtimeRevision(), Profile: "generic", ProfileVersion: "v1", Plan: cloneSimulationPlan(plan),
	}
	initial, err := newSimulation(ctx, archive)
	if err != nil {
		return SimulationArchive{}, err
	}
	archive.InitialState, err = initial.state(ctx)
	if err != nil {
		return SimulationArchive{}, err
	}
	archive.Initial, err = initial.sign(archive.InitialState)
	if err != nil {
		return SimulationArchive{}, err
	}
	for i, input := range archive.Plan.Inputs {
		point, err := initial.step(ctx, input)
		if err != nil {
			return SimulationArchive{}, fmt.Errorf("input %d: %w", i+1, err)
		}
		archive.Steps = append(archive.Steps, point)
	}
	return archive, nil
}

func VerifySimulation(ctx context.Context, archive SimulationArchive) (SimulationResult, error) {
	if len(archive.Steps) != len(archive.Plan.Inputs) {
		return SimulationResult{}, errors.New("simulation archive requires a checkpoint for every input")
	}
	actual, err := newSimulation(ctx, archive)
	if err != nil {
		return SimulationResult{}, err
	}
	result := SimulationResult{RecordedRevision: archive.RuntimeRevision, RuntimeRevision: runtimeRevision()}
	initial, err := actual.checkpoint(ctx)
	if err != nil {
		return result, err
	}
	result.FinalDigest = initial.Digest
	initialDigest, err := simulationDigest(archive.InitialState)
	if err != nil {
		return result, err
	}
	if initialDigest != archive.Initial.Digest {
		result.Divergence = &Divergence{Step: 0, Reason: "state_digest",
			Expected: archive.Initial, Actual: SimulationCheckpoint{Digest: initialDigest, Events: initial.Events}}
		return result, nil
	}
	if difference := compareCheckpoint(0, archive.Initial, initial); difference != nil {
		result.Divergence = difference
		return result, nil
	}
	for i, input := range archive.Plan.Inputs {
		point, stepErr := actual.step(ctx, input)
		if stepErr != nil {
			return result, fmt.Errorf("input %d: %w", i+1, stepErr)
		}
		result.ExecutedSteps, result.FinalDigest = i+1, point.Digest
		if difference := compareCheckpoint(i+1, archive.Steps[i], point); difference != nil {
			result.Divergence = difference
			return result, nil
		}
	}
	result.Matched = true
	return result, nil
}

type simulationRun struct {
	space  *world.Space
	ids    []foundation.EntityID
	cursor runtimeevents.Cursor
}

func newSimulation(ctx context.Context, archive SimulationArchive) (simulationRun, error) {
	if archive.Type != SimulationType || archive.Version != SimulationVersion ||
		archive.Runtime != FixedLocalRuntime || archive.Profile != "generic" || archive.ProfileVersion != "v1" ||
		archive.TickNS != int64(simulationTick) {
		return simulationRun{}, errors.New("unsupported deterministic Runtime contract")
	}
	plan := archive.Plan
	if plan.ScenarioID != SimulationPreset || len(plan.Initial) == 0 || len(plan.Initial) > 16 ||
		len(plan.Inputs) == 0 || len(plan.Inputs) > 256 {
		return simulationRun{}, errors.New("invalid deterministic simulation plan")
	}
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -32, Y: -32}, Max: foundation.Vec2{X: 32, Y: 32}}
	kernel, err := world.New(world.Config{ID: "simulation-replay", CaptureLifecycle: true, Spaces: []world.SpaceConfig{{
		ID: "replay-space", ChunkSize: 8, IndexSize: 4, TickInterval: simulationTick, EventLimit: 128, Bounds: bounds,
		Cells: []partition.Cell{
			{ID: "west", Bounds: foundation.Bounds{Min: bounds.Min, Max: foundation.Vec2{Y: bounds.Max.Y}}},
			{ID: "east", Bounds: foundation.Bounds{Min: foundation.Vec2{Y: bounds.Min.Y}, Max: bounds.Max}},
		},
	}}})
	if err != nil {
		return simulationRun{}, err
	}
	space, _ := kernel.Space("replay-space")
	run := simulationRun{space: space, ids: make([]foundation.EntityID, 0, len(plan.Initial))}
	for _, pos := range plan.Initial {
		id, err := space.Spawn(ctx, entity.Spec{Kind: simulationActorKind, Position: pos})
		if err != nil {
			return simulationRun{}, err
		}
		run.ids = append(run.ids, id)
	}
	return run, nil
}

func (r *simulationRun) step(ctx context.Context, input SimulationInput) (SimulationCheckpoint, error) {
	switch input.Kind {
	case "tick":
		result, err := r.space.Step(ctx)
		if err != nil {
			return SimulationCheckpoint{}, err
		}
		if len(result.MotionErrors) != 0 {
			return SimulationCheckpoint{}, result.MotionErrors[0].Err
		}
		for _, event := range result.Events {
			if event.Err != nil {
				return SimulationCheckpoint{}, event.Err
			}
		}
	case "move":
		if input.Position == nil {
			return SimulationCheckpoint{}, errors.New("move input requires a position")
		}
		if err := r.space.Apply(ctx, entity.Command{Kind: entity.Move, Target: input.EntityID, Vector: *input.Position}); err != nil {
			return SimulationCheckpoint{}, err
		}
	case "schedule-component":
		if input.DeadlineNS <= 0 || input.DeadlineNS > foundation.SimTime(time.Minute) || len(input.Value) == 0 || len(input.Value) > 64 {
			return SimulationCheckpoint{}, errors.New("invalid logical timer input")
		}
		_, err := r.space.Schedule(ctx, input.DeadlineNS, entity.Command{
			Kind: entity.SetComponent, Target: input.EntityID, Key: "replay-phase",
			Component: entity.Component{Public: true, Data: []byte(input.Value)},
		})
		if err != nil {
			return SimulationCheckpoint{}, err
		}
	default:
		return SimulationCheckpoint{}, errors.New("unsupported simulation input")
	}
	return r.checkpoint(ctx)
}

func (r *simulationRun) state(ctx context.Context) (SimulationState, error) {
	state := SimulationState{Entities: make([]SimulationEntity, 0, len(r.ids))}
	state.Tick, state.TimeNS = r.space.Time()
	for _, id := range r.ids {
		detail, err := r.space.InspectEntity(ctx, id)
		if err != nil {
			return SimulationState{}, err
		}
		if detail.ComponentsOmitted || detail.GhostsOmitted || detail.ScheduledOmitted {
			return SimulationState{}, errors.New("state inspection exceeded the deterministic replay budget")
		}
		entity := SimulationEntity{
			ID: detail.ID, Kind: detail.Kind, Position: detail.Position, Velocity: detail.Velocity,
			Version: detail.Version, ViewVersion: detail.ViewVersion, AuthorityCell: detail.Authority.Cell,
			SpatialCell: detail.SpatialCell, Epoch: detail.Authority.Epoch, Components: detail.Components,
			Timers: make([]SimulationTimer, 0, len(detail.Scheduled)),
		}
		for _, timer := range detail.Scheduled {
			entity.Timers = append(entity.Timers, SimulationTimer{ID: uint64(timer.ID), DeadlineNS: timer.At, Group: timer.Group})
		}
		state.Entities = append(state.Entities, entity)
	}
	return state, nil
}

func (r *simulationRun) checkpoint(ctx context.Context) (SimulationCheckpoint, error) {
	state, err := r.state(ctx)
	if err != nil {
		return SimulationCheckpoint{}, err
	}
	return r.sign(state)
}

func simulationDigest(state SimulationState) (string, error) {
	encoded, err := json.Marshal(state)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:]), nil
}

func (r *simulationRun) sign(state SimulationState) (SimulationCheckpoint, error) {
	digest, err := simulationDigest(state)
	if err != nil {
		return SimulationCheckpoint{}, err
	}
	point := SimulationCheckpoint{Digest: digest, Events: []SimulationEvent{}}
	page := r.space.ReadLifecycleEvents(r.cursor, runtimeevents.MaxPage, runtimeevents.Filter{})
	if page.More || page.Dropped || page.Expired || page.Ahead {
		return SimulationCheckpoint{}, errors.New("Runtime lifecycle evidence is incomplete")
	}
	for _, event := range page.Events {
		point.Events = append(point.Events, SimulationEvent{
			Type: event.Type, Sequence: event.Sequence, EntityID: event.Entity, Cell: event.Cell, Epoch: event.Epoch,
			Tick: event.Tick, TimeNS: event.SimTime, TimerID: event.TimerID, Outcome: event.Outcome,
		})
	}
	r.cursor = page.Next
	return point, nil
}

func compareCheckpoint(step int, expected, actual SimulationCheckpoint) *Divergence {
	var reason string
	switch {
	case expected.Digest != actual.Digest:
		reason = "state_digest"
	case !slices.Equal(expected.Events, actual.Events):
		reason = "runtime_events"
	default:
		return nil
	}
	return &Divergence{Step: step, Reason: reason, Expected: expected, Actual: actual}
}

func runtimeRevision() string {
	if build, ok := debug.ReadBuildInfo(); ok {
		for _, item := range build.Settings {
			if item.Key == "vcs.revision" {
				return item.Value
			}
		}
	}
	return ""
}
