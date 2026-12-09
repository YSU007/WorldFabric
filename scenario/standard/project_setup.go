package standard

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario"
)

type projectSetup struct {
	Seed          *uint64              `json:"seed,string,omitempty"`
	InitialState  projectInitialState  `json:"initialState,omitzero"`
	Configuration projectConfiguration `json:"configuration,omitzero"`
}

type projectInitialState struct {
	ActorPosition *foundation.Vec2 `json:"actorPosition,omitempty"`
}

type projectConfiguration struct {
	MMORadius *float64 `json:"mmoAOIRadius,omitempty"`
	SLGSpeed  *float64 `json:"slgMarchSpeed,omitempty"`
	TileDepth uint8    `json:"spatialTileDepth,omitempty"`
}

func (d projectCase) validSettings(profile string) bool {
	if !d.RequiredResources.valid() || len(d.Tags) > 8 || d.TimeoutMS != 0 && (d.TimeoutMS < 100 || d.TimeoutMS > 30_000) {
		return false
	}
	for index, tag := range d.Tags {
		if !validProjectIdentifier(tag) || slices.Contains(d.Tags[:index], tag) {
			return false
		}
	}
	// Both standard profiles start in West, outside the SLG obstacle.
	if position := d.InitialState.ActorPosition; position != nil &&
		(!position.Valid() || position.X < -28 || position.X > -3 || position.Y < -15 || position.Y > 15) {
		return false
	}
	config := d.Configuration
	return config.TileDepth <= 8 && (config.MMORadius == nil || profile == "mmo" && *config.MMORadius >= 2 && *config.MMORadius <= 32) &&
		(config.SLGSpeed == nil || profile == "slg" && *config.SLGSpeed >= 1 && *config.SLGSpeed <= 32)
}

func (s projectSetup) actorPosition(defaultPosition foundation.Vec2) foundation.Vec2 {
	position := defaultPosition
	if s.InitialState.ActorPosition != nil {
		position = *s.InitialState.ActorPosition
	}
	if s.Seed != nil {
		// Use one stable PCG sample to move the actor by less than one unit along Y.
		random := rand.NewPCG(*s.Seed, 0x8a5cd789635d2dff)
		position.Y += float64(int64(random.Uint64()%2047)-1023) / 1024
	}
	return position
}

func (s projectSetup) marchSpeed() float64 {
	if s.Configuration.SLGSpeed != nil {
		return *s.Configuration.SLGSpeed
	}
	return 10
}

func (s projectSetup) recordInitial(actor v1.Detail, evidence *scenario.RuntimeEvidence, profile string) error {
	if s.Seed == nil && s.InitialState.ActorPosition == nil {
		return nil
	}
	defaultPosition := foundation.Vec2{X: -8}
	if profile == "slg" {
		defaultPosition.X = -10
	}
	if want := s.actorPosition(defaultPosition); actor.Position != want {
		return fmt.Errorf("initial Runtime position %v differs from configured position %v", actor.Position, want)
	}
	evidence.Measurements = append(evidence.Measurements,
		scenario.Measurement{Name: "initial.actor.x", Value: strconv.FormatFloat(actor.Position.X, 'f', -1, 64), Unit: "world units", Source: "management.entity"},
		scenario.Measurement{Name: "initial.actor.y", Value: strconv.FormatFloat(actor.Position.Y, 'f', -1, 64), Unit: "world units", Source: "management.entity"},
	)
	if s.Seed != nil {
		evidence.Measurements = append(evidence.Measurements, scenario.Measurement{
			Name: "scenario.seed", Value: strconv.FormatUint(*s.Seed, 10), Unit: "uint64", Source: "scenario.catalog",
		})
	}
	return nil
}

func (s projectSetup) recordPlayerAOI(ctx context.Context, run *crossingScenario) error {
	if s.Configuration.MMORadius == nil {
		return nil
	}
	view, err := run.runner.PlayerView(ctx, run.state.InstanceID)
	if err != nil {
		return err
	}
	if view.Radius != *s.Configuration.MMORadius {
		return fmt.Errorf("Runtime player view radius %g differs from configured radius %g", view.Radius, *s.Configuration.MMORadius)
	}
	run.evidence.Measurements = append(run.evidence.Measurements,
		scenario.Measurement{Name: "initial.aoi.radius", Value: strconv.FormatFloat(view.Radius, 'f', -1, 64), Unit: "world units", Source: "mmo.player-view"},
		scenario.Measurement{Name: "initial.aoi.visible", Value: strconv.Itoa(len(view.Visible)), Unit: "entities", Source: "mmo.player-view"},
	)
	return nil
}

func (s projectSetup) checkMarchSpeed(ctx context.Context, run *crossingScenario) error {
	troop, err := run.runner.Troop(ctx, run.state.InstanceID)
	if err != nil {
		return err
	}
	path := troop.Waypoints
	if len(path) < 2 {
		return fmt.Errorf("Runtime route has %d timed waypoints", len(path))
	}
	var distance float64
	for index := 1; index < len(path); index++ {
		start, end := path[index-1].Position, path[index].Position
		distance += math.Hypot(end.X-start.X, end.Y-start.Y)
	}
	elapsed := path[len(path)-1].At.Sub(path[0].At)
	expected := distance / *s.Configuration.SLGSpeed * float64(time.Second)
	// Each real movement segment can round up once to its timer resolution.
	if elapsed <= 0 || math.Abs(float64(elapsed)-expected) > float64(len(path))*float64(time.Nanosecond) {
		return fmt.Errorf("Runtime route traveled %g world units in %s at configured speed %g", distance, elapsed, *s.Configuration.SLGSpeed)
	}
	speed := distance / elapsed.Seconds()
	for _, measurement := range run.evidence.Measurements {
		if measurement.Name == "slg.march.speed" {
			return nil
		}
	}
	run.evidence.Measurements = append(run.evidence.Measurements, scenario.Measurement{
		Name: "slg.march.speed", Value: strconv.FormatFloat(speed, 'f', 6, 64), Unit: "world units/s", Source: "slg.player-route",
	})
	return nil
}

// ProjectResources identifies the resources a configured project case needs
// before it sends any input. Counts refer to the isolated Runtime and its selected Space.
type ProjectResources struct {
	Spaces   int `json:"minSpaces,omitempty"`
	Cells    int `json:"minCells,omitempty"`
	Entities int `json:"minEntities,omitempty"`
}

func (r ProjectResources) valid() bool {
	return r.Spaces >= 0 && r.Spaces <= 8 && r.Cells >= 0 && r.Cells <= 32 &&
		r.Entities >= 0 && r.Entities <= 64
}

func (r ProjectResources) check(ctx context.Context, run *crossingScenario) error {
	space := run.caps.Spaces[0]
	check := func(name, source string, minimum, found int) error {
		if minimum == 0 {
			return nil
		}
		run.evidence.Measurements = append(run.evidence.Measurements, scenario.Measurement{
			Name: "resources." + name, Value: strconv.Itoa(found), Unit: name, Source: source,
		})
		if found < minimum {
			return fmt.Errorf("%w: at least %d %s required, Runtime reported %d", scenario.ErrUnsupported, minimum, name, found)
		}
		return nil
	}
	if err := check("spaces", "management.capabilities", r.Spaces, len(run.caps.Spaces)); err != nil {
		return err
	}
	if err := check("cells", "management.capabilities", r.Cells, len(space.Cells)); err != nil || r.Entities == 0 {
		return err
	}
	snapshot, err := run.backend.Snapshot(ctx, v1.Query{
		World: run.caps.WorldID, Space: space.ID, Bounds: space.Bounds, Limit: 1,
	})
	if err != nil {
		return err
	}
	if snapshot.InstanceID != run.state.InstanceID || snapshot.WorldID != run.caps.WorldID ||
		snapshot.SpaceID != space.ID || snapshot.TotalEntities == nil || snapshot.CountScope != "space" {
		return fmt.Errorf("%w: scoped entity count unavailable", scenario.ErrUnsupported)
	}
	return check("entities", "management.snapshot", r.Entities, *snapshot.TotalEntities)
}
