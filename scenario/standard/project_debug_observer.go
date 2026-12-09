package standard

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario"
)

type projectDebugObserver struct {
	Alias         string                         `json:"alias"`
	Target        string                         `json:"target,omitempty"`
	Position      *foundation.Vec2               `json:"position,omitempty"`
	Configuration *v1.DebugObserverConfiguration `json:"configuration,omitempty"`
}

func (step projectStep) debugObserverOperation() (string, bool) {
	switch step.Kind {
	case "create-debug-observer":
		return v1.ObserverCreate, true
	case "configure-debug-observer":
		return v1.ObserverConfigure, true
	case "reset-debug-observer":
		return v1.ObserverReset, true
	case "resync-debug-observer":
		return v1.ObserverResync, true
	case "remove-debug-observer":
		return v1.ObserverRemove, true
	case "assert-debug-observer", "await-debug-membership":
		return "", true
	default:
		return "", false
	}
}

func (step projectStep) validDebugObserver() bool {
	debug := step.Debug
	if debug == nil || !validProjectIdentifier(debug.Alias) || step.Vector != nil || step.Cell != "" || step.Epoch != "" ||
		step.Event != "" || step.Effective != nil || step.Override != nil || step.TileCount != nil || step.TileKind != "" {
		return false
	}
	action, _ := step.debugObserverOperation()
	if action != v1.ObserverCreate && (debug.Target != "" || debug.Position != nil) ||
		action == v1.ObserverCreate && !validDebugAnchor(debug) {
		return false
	}
	if conf := debug.Configuration; conf != nil {
		if conf.ValidateCadence() != nil {
			return false
		}
		config := world.ObserverConfiguration{Shape: world.ObserverShape(conf.Shape), Radius: conf.Radius, Width: conf.Width,
			Height: conf.Height, Hysteresis: conf.Hysteresis, Offset: conf.Offset, MaxEntities: conf.MaxEntities, Enabled: conf.Enabled,
			UpdateInterval: time.Duration(conf.UpdateIntervalMS) * time.Millisecond}
		if _, _, err := config.Regions(config.Offset); err != nil {
			return false
		}
	}
	if step.Kind == "await-debug-membership" {
		return debug.Configuration == nil && step.Members != nil && validProjectMembers(step.Members, world.MaxDebugMembership)
	}
	switch action {
	case v1.ObserverCreate, v1.ObserverConfigure:
		return debug.Configuration != nil && step.Members == nil
	case "":
		return (debug.Configuration != nil || step.Members != nil) && validProjectMembers(step.Members, world.MaxDebugMembership)
	default:
		return debug.Configuration == nil && step.Members == nil
	}
}

func validDebugAnchor(debug *projectDebugObserver) bool {
	if debug.Position != nil {
		return debug.Target == "" && debug.Position.Valid()
	}
	return debug.Target == "actor" || debug.Target == "target"
}

func (step projectStep) trackDebugObserver(leases map[string]bool) bool {
	action, debug := step.debugObserverOperation()
	if !debug {
		return true
	}
	alias := step.Debug.Alias
	if action == v1.ObserverCreate {
		if leases[alias] {
			return false
		}
		leases[alias] = true
		return true
	}
	if !leases[alias] {
		return false
	}
	if action == v1.ObserverRemove {
		delete(leases, alias)
	}
	return true
}

func validProjectMembers(members []string, limit int) bool {
	if len(members) > limit {
		return false
	}
	seen := make(map[string]bool, len(members))
	for _, raw := range members {
		id, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || id == 0 || strconv.FormatUint(id, 10) != raw || seen[raw] {
			return false
		}
		seen[raw] = true
	}
	return true
}

func (s *crossingScenario) projectDebugObserver(ctx context.Context, action string, step projectStep) error {
	reader, ok := s.backend.(v1.DebugObserverReader)
	if !ok {
		return fmt.Errorf("%w: Debug Observer inspection", scenario.ErrUnsupported)
	}
	debug := step.Debug
	scope := v1.ControlScope{InstanceID: s.state.InstanceID, WorldID: s.caps.WorldID, SpaceID: s.caps.Spaces[0].ID}
	id := s.debugIDs[debug.Alias]
	command := v1.DebugObserverCommand{Action: action, ID: id, Configuration: debug.Configuration}
	query := v1.DebugObserverQuery{World: scope.WorldID, Space: scope.SpaceID, Observer: id}
	if step.Kind == "await-debug-membership" {
		return s.projectAwaitDebugMembership(ctx, reader, scope, query, step)
	}
	if action == v1.ObserverCreate {
		command.RequestID, command.Position = step.ID, debug.Position
		switch debug.Target {
		case "actor":
			command.Target = s.state.Actor
		case "target":
			command.Target = s.state.Target
		}
	} else {
		current, err := projectReadDebugObserver(ctx, reader, scope, query, debug.Alias)
		if err != nil {
			return err
		}
		if action == "" {
			return s.projectAssertDebugObserver(step, current)
		}
		if action != v1.ObserverResync {
			command.ExpectedRevision = current.Revision
		}
	}
	control, ok := s.backend.(v1.DebugObserverControlBackend)
	if !ok || !control.DebugObserverControlEnabled() {
		return fmt.Errorf("%w: Debug Observer control", scenario.ErrUnsupported)
	}
	result, err := control.ManageDebugObserver(ctx, scope, command)
	if err != nil {
		return err
	}
	if result.ControlScope != scope || result.ID == 0 || id != 0 && result.ID != id || result.Action != action {
		return fmt.Errorf("Debug Observer %q returned a different operation receipt", debug.Alias)
	}
	if action == v1.ObserverRemove {
		delete(s.debugIDs, debug.Alias)
		return nil
	}
	if result.Observer == nil || result.Observer.ID != result.ID {
		return fmt.Errorf("Debug Observer %q did not publish an accepted Runtime sample", debug.Alias)
	}
	if s.debugIDs == nil {
		s.debugIDs = make(map[string]uint64)
	}
	s.debugIDs[debug.Alias] = result.ID
	s.recordDebugMeasurement(step.ID+".observer.revision", strconv.FormatUint(result.Observer.Revision, 10), "revision")
	return nil
}

func projectReadDebugObserver(ctx context.Context, reader v1.DebugObserverReader, scope v1.ControlScope,
	query v1.DebugObserverQuery, alias string,
) (*v1.DebugObserver, error) {
	current, err := reader.DebugObservers(ctx, query)
	if err != nil {
		return nil, err
	}
	if current.Observer == nil || current.Observer.ID != query.Observer || current.InstanceID != scope.InstanceID ||
		current.WorldID != scope.WorldID || current.SpaceID != scope.SpaceID {
		return nil, fmt.Errorf("Debug Observer %q returned a different Runtime sample", alias)
	}
	return current.Observer, nil
}

func (s *crossingScenario) projectAwaitDebugMembership(ctx context.Context, reader v1.DebugObserverReader,
	scope v1.ControlScope, query v1.DebugObserverQuery, step projectStep,
) error {
	budget := 4 * time.Second
	if step.TimeoutMS != 0 {
		budget = time.Duration(step.TimeoutMS) * time.Millisecond
	}
	wait, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		sample, err := projectReadDebugObserver(wait, reader, scope, query, step.Debug.Alias)
		if err != nil {
			return err
		}
		if !sample.Effective.Enabled || sample.Effective.UpdateIntervalMS == 0 {
			return fmt.Errorf("%w: Debug Observer %q does not have an active sampling cadence", scenario.ErrUnsupported, step.Debug.Alias)
		}
		mismatch := s.projectAssertDebugObserver(step, sample)
		if mismatch == nil {
			return nil
		}
		select {
		case <-wait.Done():
			return fmt.Errorf("%s: %w", mismatch, wait.Err())
		case <-ticker.C:
		}
	}
}

func (s *crossingScenario) projectAssertDebugObserver(step projectStep, sample *v1.DebugObserver) error {
	if want := step.Debug.Configuration; want != nil && sample.Effective != *want {
		return fmt.Errorf("Debug Observer %q effective configuration %+v, expected %+v", step.Debug.Alias, sample.Effective, *want)
	}
	if step.Members != nil {
		want, actual := slices.Clone(step.Members), slices.Clone(sample.Membership)
		slices.Sort(want)
		slices.Sort(actual)
		if !slices.Equal(want, actual) {
			return fmt.Errorf("Debug Observer %q membership %v, expected %v", step.Debug.Alias, actual, want)
		}
	}
	s.recordDebugMeasurement(step.ID+".observer.members", strconv.Itoa(len(sample.Membership)), "entities")
	return nil
}

func (s *crossingScenario) recordDebugMeasurement(name, value, unit string) {
	s.evidence.Measurements = append(s.evidence.Measurements, scenario.Measurement{
		Name: name, Value: value, Unit: unit, Source: "management.debug-observer",
	})
}
