package standard

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/spatial"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario"
)

func (step projectStep) isPlayerAOIStep() bool {
	return step.Kind == "configure-player-aoi" || step.Kind == "reset-player-aoi" ||
		step.Kind == "assert-player-aoi" || step.Kind == "assert-player-membership" || step.Kind == "await-player-membership"
}

func (step projectStep) observationRequirements() []string {
	if action, debug := step.debugObserverOperation(); debug {
		if step.Kind == "await-debug-membership" {
			return []string{v1.DebugObserversQuery, v1.DebugObserverPeriodicQuery}
		}
		if action == "" {
			return []string{v1.DebugObserversQuery}
		}
		return []string{v1.DebugObserversQuery, v1.DebugObserverControlAction}
	}
	switch step.Kind {
	case "configure-player-aoi", "reset-player-aoi":
		return []string{v1.PlayerObserverQuery, v1.PlayerObserverControlAction}
	case "assert-player-aoi", "assert-player-membership", "await-player-membership":
		return []string{v1.PlayerObserverQuery}
	case "assert-world-tiles", "record-tile-revision", "assert-tile-revision":
		if step.TileKind != "" {
			return []string{v1.SpatialTilesQuery, v1.SpatialTileKindsQuery}
		}
		return []string{v1.SpatialTilesQuery}
	}
	return nil
}

func (step projectStep) validObservation() bool {
	if step.Vector != nil || step.Cell != "" || step.Epoch != "" || step.Event != "" ||
		step.Effective != nil && step.Kind != "assert-player-aoi" || step.TileKind != "" && !step.isSpatialTileStep() {
		return false
	}
	switch step.Kind {
	case "configure-player-aoi":
		o := step.Override
		return o != nil && (o.Radius != nil || o.Hysteresis != nil || o.MaxEntities != nil) &&
			(o.Radius == nil || *o.Radius > 0 && *o.Radius <= 64) &&
			(o.Hysteresis == nil || *o.Hysteresis >= 0 && *o.Hysteresis <= 64) &&
			(o.MaxEntities == nil || *o.MaxEntities >= 1 && *o.MaxEntities <= 64) &&
			step.Members == nil && step.TileCount == nil
	case "reset-player-aoi":
		return step.Override == nil && step.Members == nil && step.TileCount == nil
	case "assert-player-aoi":
		effective := step.Effective
		return effective != nil && effective.Radius > 0 && effective.Radius <= 64 &&
			effective.Hysteresis >= 0 && effective.Hysteresis <= 64 &&
			effective.MaxEntities >= 0 && effective.MaxEntities <= 64 &&
			step.Override == nil && step.Members == nil && step.TileCount == nil
	case "assert-player-membership", "await-player-membership":
		if step.Override != nil || step.TileCount != nil || step.Members == nil || len(step.Members) > 64 {
			return false
		}
		return validProjectMembers(step.Members, 64)
	case "record-tile-revision", "assert-tile-revision":
		return step.Override == nil && step.Members == nil && step.TileCount == nil &&
			(step.TileKind == "" || spatial.ValidTileKind(step.TileKind)) &&
			(step.Kind == "record-tile-revision" || validProjectIdentifier(step.TileBaseline))
	case "assert-world-tiles":
		return step.Override == nil && step.Members == nil && step.TileCount != nil && *step.TileCount <= 64 &&
			(step.TileKind == "" || spatial.ValidTileKind(step.TileKind))
	}
	return false
}

func (s *crossingScenario) projectObservationStep(step scenario.Step, config projectStep) scenario.Step {
	if operation, debug := config.debugObserverOperation(); debug {
		if operation != "" {
			step.Kind = scenario.Command
		} else if config.Kind == "await-debug-membership" {
			step.Kind = scenario.Await
		}
		step.Execute = func(ctx context.Context) error { return s.projectDebugObserver(ctx, operation, config) }
		return step
	}
	switch config.Kind {
	case "configure-player-aoi", "reset-player-aoi":
		step.Kind = scenario.Command
		step.Execute = func(ctx context.Context) error { return s.projectPlayerAOI(ctx, config.ID, config.Override) }
	case "assert-player-aoi":
		step.Execute = func(ctx context.Context) error {
			return s.projectAssertAOI(ctx, *config.Effective)
		}
	case "assert-player-membership", "await-player-membership":
		if config.Kind == "await-player-membership" {
			step.Kind = scenario.Await
		}
		step.Execute = func(ctx context.Context) error { return s.projectPlayerMembership(ctx, config) }
	case "record-tile-revision", "assert-tile-revision":
		if config.Kind == "record-tile-revision" {
			step.Kind = scenario.Setup
		}
		step.Execute = func(ctx context.Context) error { return s.projectTileRevision(ctx, config) }
	case "assert-world-tiles":
		step.Execute = func(ctx context.Context) error {
			return s.projectWorldTiles(ctx, config.ID, config.TileKind, *config.TileCount)
		}
	}
	return step
}

func (s *crossingScenario) projectPlayerAOI(ctx context.Context, name string, override *profile.PlayerAOIOverride) error {
	control, ok := s.backend.(v1.PlayerObserverControlBackend)
	reader, readable := s.backend.(v1.PlayerObserverReader)
	if !ok || !readable || !control.PlayerObserverControlEnabled() {
		return fmt.Errorf("%w: Player Observer configuration", scenario.ErrUnsupported)
	}
	target := v1.ControlScope{InstanceID: s.state.InstanceID, WorldID: s.caps.WorldID, SpaceID: s.caps.Spaces[0].ID}
	previous, err := reader.PlayerObserver(ctx, target.WorldID, target.SpaceID, s.state.Actor)
	if err != nil {
		return err
	}
	action := v1.ObserverConfigure
	if override == nil {
		action = v1.ObserverReset
	}
	result, err := control.ManagePlayerObserver(ctx, target, v1.PlayerObserverCommand{
		Action: action, Entity: s.state.Actor, Override: override, ExpectedRevision: previous.Configuration.Revision,
	})
	if err != nil {
		return err
	}
	view, err := s.runner.PlayerView(ctx, target.InstanceID)
	if err != nil {
		return err
	}
	if result.ControlScope != target || view.AOI == nil || view.AOI.Revision != previous.Configuration.Revision+1 ||
		view.AOI.Revision != result.Configuration.Revision || view.AOI.Effective != result.Configuration.Effective {
		return fmt.Errorf("configured revision differs from the actual player view")
	}
	s.evidence.Measurements = append(s.evidence.Measurements, scenario.Measurement{
		Name: name + ".aoi.revision", Value: strconv.FormatUint(view.AOI.Revision, 10), Unit: "revision", Source: "mmo.player-view",
	})
	return nil
}

func (s *crossingScenario) projectAssertAOI(ctx context.Context, want profile.PlayerAOISettings) error {
	view, err := s.runner.PlayerView(ctx, s.state.InstanceID)
	if err != nil {
		return err
	}
	if view.AOI == nil {
		return fmt.Errorf("%w: Player Observer configuration", scenario.ErrUnsupported)
	}
	if view.AOI.Effective != want {
		return fmt.Errorf("effective Player AOI %+v at revision %d, expected %+v", view.AOI.Effective, view.AOI.Revision, want)
	}
	return nil
}

func (s *crossingScenario) projectPlayerMembership(ctx context.Context, step projectStep) error {
	expected := make([]foundation.EntityID, 0, len(step.Members))
	for _, raw := range step.Members {
		id, _ := strconv.ParseUint(raw, 10, 64) // Validated when loading the catalog.
		expected = append(expected, foundation.EntityID(id))
	}
	slices.Sort(expected)
	await := step.Kind == "await-player-membership"
	var ticks <-chan time.Time
	if await {
		budget := 4 * time.Second
		if step.TimeoutMS != 0 {
			budget = time.Duration(step.TimeoutMS) * time.Millisecond
		}
		wait, cancel := context.WithTimeout(ctx, budget)
		defer cancel()
		ctx = wait
		ticker := time.NewTicker(30 * time.Millisecond)
		defer ticker.Stop()
		ticks = ticker.C
	}
	for {
		view, err := s.runner.PlayerView(ctx, s.state.InstanceID)
		if err != nil {
			return err
		}
		if view.AOI == nil {
			return fmt.Errorf("%w: Player Observer membership", scenario.ErrUnsupported)
		}
		actual := playerViewIDs(view)
		slices.Sort(actual)
		if slices.Equal(actual, expected) {
			s.evidence.Measurements = append(s.evidence.Measurements, scenario.Measurement{
				Name: step.ID + ".aoi.members", Value: strconv.Itoa(len(actual)), Unit: "entities", Source: "mmo.player-view",
			})
			return nil
		}
		mismatch := fmt.Errorf("Player Observer membership %v at revision %d, expected %v", actual, view.AOI.Revision, expected)
		if !await {
			return mismatch
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s: %w", mismatch, ctx.Err())
		case <-ticks:
		}
	}
}

func (step projectStep) isSpatialTileStep() bool {
	return step.Kind == "assert-world-tiles" || step.Kind == "record-tile-revision" || step.Kind == "assert-tile-revision"
}

func (step projectStep) trackTileBaseline(baselines map[string]string) bool {
	switch step.Kind {
	case "record-tile-revision":
		baselines[step.ID] = step.TileKind
	case "assert-tile-revision":
		kind, found := baselines[step.TileBaseline]
		return found && kind == step.TileKind
	}
	return true
}

func (s *crossingScenario) projectTileRevision(ctx context.Context, step projectStep) error {
	space := s.caps.Spaces[0]
	query := v1.TileQuery{World: s.caps.WorldID, Space: space.ID, Kind: step.TileKind, Level: 1, Width: 2, Height: 2}
	current, err := s.projectTilePage(ctx, query)
	if err != nil {
		return err
	}
	if step.Kind == "record-tile-revision" {
		if s.tileBaselines == nil {
			s.tileBaselines = make(map[string]v1.SpatialTilePage)
		}
		s.tileBaselines[step.ID] = current
	} else {
		baseline := s.tileBaselines[step.TileBaseline]
		if current.Revision <= baseline.Revision ||
			slices.EqualFunc(current.Tiles, baseline.Tiles, func(a, b v1.SpatialTile) bool {
				return a.LogicalCount == b.LogicalCount
			}) {
			return fmt.Errorf("tile revision %d after baseline %d did not advance with an observed tile population change",
				current.Revision, baseline.Revision)
		}
	}
	s.evidence.Measurements = append(s.evidence.Measurements, scenario.Measurement{
		Name: step.ID + ".tiles.revision", Value: strconv.FormatUint(current.Revision, 10), Unit: "revision", Source: "management.spatial-tiles",
	})
	return nil
}

func (s *crossingScenario) projectWorldTiles(ctx context.Context, name, kind string, expected uint64) error {
	query := v1.TileQuery{World: s.caps.WorldID, Space: s.caps.Spaces[0].ID, Kind: kind, Width: 1, Height: 1}
	page, err := s.projectTilePage(ctx, query)
	if err != nil {
		return err
	}
	if page.Tiles[0].Bounds != page.WorldBounds || page.LogicalCount != expected || page.Tiles[0].LogicalCount != expected {
		return fmt.Errorf("full Space tile count %d at revision %d, expected %d with complete coverage",
			page.LogicalCount, page.Revision, expected)
	}
	source := "management.spatial-tiles"
	if kind != "" {
		source += " (kind=" + kind + ")"
	}
	s.evidence.Measurements = append(s.evidence.Measurements, scenario.Measurement{
		Name: name + ".tiles.entities", Value: strconv.FormatUint(page.LogicalCount, 10), Unit: "entities", Source: source,
	})
	return nil
}

func (s *crossingScenario) projectTilePage(ctx context.Context, query v1.TileQuery) (v1.SpatialTilePage, error) {
	reader, ok := s.backend.(v1.SpatialTileReader)
	if !ok {
		return v1.SpatialTilePage{}, fmt.Errorf("%w: full Space tiles", scenario.ErrUnsupported)
	}
	space := s.caps.Spaces[0]
	if query.Kind != "" && !slices.Contains(space.SpatialTileKinds, query.Kind) {
		return v1.SpatialTilePage{}, fmt.Errorf("%w: no spatial tile index for kind %q", scenario.ErrUnsupported, query.Kind)
	}
	page, err := reader.SpatialTiles(ctx, query)
	if err != nil {
		return v1.SpatialTilePage{}, err
	}
	if !page.Matches(query, s.state.InstanceID) || page.Coverage != v1.TileCoverageComplete ||
		page.Consistency != v1.TileConsistencySpace || page.TopologyVersion != space.TopologyVersion ||
		page.WorldBounds != space.Bounds || page.Revision == 0 {
		return v1.SpatialTilePage{}, fmt.Errorf("Space tiles lack a complete sample at the expected topology")
	}
	return page, nil
}
