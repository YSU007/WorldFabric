package standard

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"distributed_world_engine/internal/runtimeevents"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario"
)

func (s *crossingScenario) events(ctx context.Context, cursor v1.EventCursor) (v1.EventPage, error) {
	reader, ok := s.backend.(v1.EventReader)
	if !ok {
		return v1.EventPage{}, fmt.Errorf("%w: native events", scenario.ErrUnsupported)
	}
	page, err := reader.Events(ctx, v1.EventQuery{
		World: s.caps.WorldID, Space: s.caps.Spaces[0].ID, Entity: s.state.Actor, After: cursor,
	})
	if err != nil {
		return v1.EventPage{}, err
	}
	if len(page.Gap) != 0 || page.More || page.Next.Generation == "" {
		return v1.EventPage{}, fmt.Errorf("incomplete native event window: gap=%v more=%v", page.Gap, page.More)
	}
	return page, nil
}

func (s *crossingScenario) observationBaseline(ctx context.Context) error {
	page, err := s.events(ctx, v1.EventCursor{})
	if err != nil {
		return err
	}
	s.eventStart = page.Next
	metricValues, err := s.backend.Diagnostics(ctx, s.caps.WorldID, s.caps.Spaces[0].ID)
	if err != nil {
		return err
	}
	where := func(entry v1.Metric) bool { return entry.Name == "simulation.time" }
	i := slices.IndexFunc(metricValues, where)
	if i < 0 {
		return fmt.Errorf("%w: simulation time", scenario.ErrUnsupported)
	}
	s.timeBefore, err = strconv.ParseInt(metricValues[i].Value, 10, 64)
	return err
}

func (s *crossingScenario) checkEvents(ctx context.Context) error {
	page, err := s.events(ctx, s.eventStart)
	if err != nil {
		return err
	}
	var spatial, authority bool
	for _, event := range page.Events {
		if event.EventOrigin != v1.NativeRuntimeEvent || event.EntityID != s.state.Actor ||
			event.InstanceID != s.state.InstanceID || event.SourceGeneration != s.eventStart.Generation {
			return errors.New("event does not belong to the isolated canonical actor")
		}
		switch {
		case event.Type == runtimeevents.SpatialChanged && event.CellID == "east":
			spatial = true
			s.evidence.Events = append(s.evidence.Events, event)
		case event.Type == runtimeevents.LocalAuthorityChanged:
			s.evidence.Events = append(s.evidence.Events, event)
			authority = authority || event.CellID == "east" && event.Epoch == s.after.Epoch
		}
	}
	if !spatial {
		return errors.New("missing native eastward crossing")
	}
	if s.sticky && len(s.evidence.Events) != 1 {
		return errors.New("unexpected authority event during sticky crossing")
	}
	if !s.sticky && !authority {
		return errors.New("missing native authority event at the current epoch")
	}
	return nil
}

func (s *crossingScenario) checkMetrics(ctx context.Context) error {
	metricValues, err := s.backend.Diagnostics(ctx, s.caps.WorldID, s.caps.Spaces[0].ID)
	if err != nil {
		return err
	}
	var timeAdvanced, hasEntities bool
	for _, metric := range metricValues {
		if metric.Name != "simulation.time" && metric.Name != "entities" {
			continue
		}
		s.evidence.Metrics = append(s.evidence.Metrics, metric)
		value, err := strconv.ParseInt(metric.Value, 10, 64)
		if err != nil {
			return err
		}
		if metric.Scope != string(s.caps.Spaces[0].ID) || metric.Source != "world.Space" || metric.SampledAt.IsZero() {
			return errors.New("invalid runtime metric scope or sampling provenance")
		}
		if metric.Name == "simulation.time" {
			timeAdvanced = metric.Unit == "nanosecond" && value > s.timeBefore
		} else {
			hasEntities = metric.Type == "gauge" && metric.Unit == "entity" && value > 0
		}
	}
	if !timeAdvanced || !hasEntities {
		return errors.New("runtime metrics did not confirm entity presence and advancing simulation time")
	}
	return nil
}

func (s *crossingScenario) checkGhost(ctx context.Context) error {
	if s.after.GhostsUnavailable || s.after.GhostsOmitted || !slices.ContainsFunc(s.after.Ghosts, func(replica v1.Ghost) bool {
		return replica.ReplicaCell == s.before.AuthorityCell && replica.SourceCell == s.after.AuthorityCell &&
			replica.Epoch == s.after.Epoch && replica.ViewVersion == s.after.ViewVersion
	}) {
		return fmt.Errorf("source Cell %q has no Ghost matching the same logical actor at Epoch %d",
			s.before.AuthorityCell, s.after.Epoch)
	}
	page, err := s.events(ctx, s.eventStart)
	if err != nil {
		return err
	}
	for _, event := range page.Events {
		if event.Type == runtimeevents.GhostCreated && event.EventOrigin == v1.NativeRuntimeEvent &&
			event.InstanceID == s.state.InstanceID && event.EntityID == s.state.Actor &&
			event.CellID == s.before.AuthorityCell && event.Epoch == s.after.Epoch {
			s.evidence.Events = append(s.evidence.Events, event)
			return nil
		}
	}
	return errors.New("missing native Ghost creation at the receiving Cell")
}
