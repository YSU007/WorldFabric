// Package local adapts an embedded World to the Management interface.
package local

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/management/internal/processmetrics"
	v1 "distributed_world_engine/management/v1"
)

type Backend struct {
	world          *world.World
	instance       string
	profile        string
	profileVersion string
	engineVersion  string
	profileMetrics []ProfileMetric
	wideCapture    chan struct{}
}

func New(w *world.World, profile string) (*Backend, error) {
	return NewWithProfileVersion(w, profile, "")
}

// NewWithProfileVersion publishes the version declared by the hosting Profile.
func NewWithProfileVersion(w *world.World, profile, version string) (*Backend, error) {
	return NewWithProfile(w, ProfileOptions{Name: profile, Version: version})
}

// NewWithProfile binds a hosted Profile and its optional diagnostic readers.
func NewWithProfile(w *world.World, options ProfileOptions) (*Backend, error) {
	profile, version := options.Name, options.Version
	if version != "" && (profile == "" || len(version) > 64 || strings.ContainsFunc(version, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune(".+-_", r))
	})) {
		return nil, errors.New("invalid Management profile version")
	}
	if err := validateProfileMetrics(profile, options.Metrics); err != nil {
		return nil, err
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil, err
	}
	b := &Backend{
		world: w, instance: hex.EncodeToString(id[:]), profile: profile, profileVersion: version,
		profileMetrics: slices.Clone(options.Metrics), wideCapture: make(chan struct{}, 1),
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		b.engineVersion = info.Main.Version
		for _, setting := range info.Settings {
			if setting.Key == "vcs.revision" {
				b.engineVersion = setting.Value
			}
		}
	}
	return b, nil
}

// InstanceID is the stable identity of this Management process.
func (b *Backend) InstanceID() string { return b.instance }

func (b *Backend) Capabilities(ctx context.Context) (v1.Capabilities, error) {
	out := v1.Capabilities{
		APIVersion: v1.Version, EngineVersion: b.engineVersion, InstanceID: b.instance, WorldID: b.world.ID(),
		Mode: "in-process", Profile: b.profile, ProfileVersion: b.profileVersion, Permissions: []string{"inspect", "diagnostics"},
		Queries: []string{"spaces", "entity", "spatial-page", "plan-timers", v1.ChunkQuery}, EventTypes: v1.ObservedEventTypes(), Control: []string{},
		Diagnostics: []string{"simulation.tick", "simulation.time", "entities", "scheduled.commands", "ghosts", "observers.open"},
		Limits: []string{"Authority identifies logical Cells; this runtime has no remote Workers.",
			"Spatial pages are live. Narrow the viewport if its query exceeds the inspection budget.",
			"Diagnostics count local scheduled commands. Durable timers are unavailable."},
	}
	out.Diagnostics = append(out.Diagnostics, processmetrics.Names()...)
	for _, metric := range b.profileMetrics {
		out.Diagnostics = append(out.Diagnostics, b.profileMetricName(metric.Name))
	}
	for _, id := range b.world.SpaceIDs() {
		if err := ctx.Err(); err != nil {
			return v1.Capabilities{}, err
		}
		s, _ := b.world.Space(id)
		if len(out.EventSources) == 0 && s.LifecycleGeneration() != "" {
			out.EventSources = []foundation.NodeID{localEventSource}
			out.Queries = append(out.Queries, "native-events", "native-event-watch", v1.TimerEventQuery)
			out.EventTypes = append(out.EventTypes, runtimeevents.WorldCreated, runtimeevents.SpaceStarted, runtimeevents.SpaceStopped, runtimeevents.GeometryPublished,
				runtimeevents.EntityCreated, runtimeevents.EntityDeleted, runtimeevents.EntityChanged, runtimeevents.SpatialChanged,
				runtimeevents.LocalAuthorityChanged, runtimeevents.AuthorityRejected, runtimeevents.TimerScheduled,
				runtimeevents.TimerCancelled, runtimeevents.TimerFired, runtimeevents.TimerFailed,
				runtimeevents.GhostCreated, runtimeevents.GhostUpdated, runtimeevents.GhostRemoved,
				runtimeevents.ObserverCreated, runtimeevents.ObserverClosed, runtimeevents.ObserverResynced,
				runtimeevents.AOIEntered, runtimeevents.AOILeft)
		}
		if s.HasProfileCommandEvents() && !slices.Contains(out.EventTypes, runtimeevents.CommandAccepted) {
			out.EventTypes = append(out.EventTypes, runtimeevents.CommandAccepted, runtimeevents.CommandCommitted,
				runtimeevents.CommandReplayed, runtimeevents.CommandRejected)
		}
		meta, err := s.InspectSpaceContext(ctx)
		if err != nil {
			return v1.Capabilities{}, normalize(err)
		}
		space := v1.Space{
			ID: id, Bounds: meta.Bounds, TopologyVersion: meta.Version, ChunkSize: meta.ChunkSize, Cadence: string(meta.Mode),
			Cells: make([]v1.Cell, 0, len(meta.Cells)), Layers: []string{"cells", "chunks", "timers"},
		}
		if meta.BoundedQuery {
			space.Layers = append(space.Layers, "entities", "authority")
			if !slices.Contains(out.Queries, v1.ViewportQuery) {
				out.Queries = append(out.Queries, v1.ViewportQuery, v1.WideViewportQuery)
			}
		}
		if meta.Ghosts {
			space.Layers = append(space.Layers, "ghosts")
		}
		for _, c := range meta.Cells {
			space.Cells = append(space.Cells, v1.Cell{ID: c.ID, Bounds: c.Bounds})
		}
		out.Spaces = append(out.Spaces, space)
	}
	return out, nil
}

func (b *Backend) space(worldID foundation.WorldID, spaceID foundation.SpaceID) (*world.Space, error) {
	if worldID == b.world.ID() {
		if s, ok := b.world.Space(spaceID); ok {
			return s, nil
		}
	}
	return nil, v1.ErrNotFound
}

func (b *Backend) Snapshot(ctx context.Context, q v1.Query) (v1.Snapshot, error) {
	return b.snapshot(ctx, q, (*world.Space).InspectEntities)
}

func (b *Backend) Viewport(ctx context.Context, q v1.Query) (v1.Snapshot, error) {
	return b.snapshot(ctx, q, (*world.Space).InspectViewport)
}

func (b *Backend) WideViewport(ctx context.Context, q v1.Query) (v1.Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return v1.Snapshot{}, err
	}
	select {
	case b.wideCapture <- struct{}{}:
		defer func() { <-b.wideCapture }()
	default:
		return v1.Snapshot{}, v1.ErrUnavailable
	}
	return b.snapshot(ctx, q, (*world.Space).InspectWideViewport)
}

func (b *Backend) snapshot(ctx context.Context, q v1.Query, inspect func(*world.Space, context.Context, world.EntitySelection) (world.EntityPage, error)) (v1.Snapshot, error) {
	if q.Worker != "" {
		return v1.Snapshot{}, v1.ErrUnsupported
	}
	s, err := b.space(q.World, q.Space)
	if err != nil {
		return v1.Snapshot{}, err
	}
	page, err := inspect(s, ctx, world.EntitySelection{
		Bounds: q.Bounds, Kind: q.Kind, Cell: q.Cell, AuthorityCell: q.AuthorityCell, After: q.After, Limit: q.Limit,
	})
	if err != nil {
		return v1.Snapshot{}, normalize(err)
	}
	result := v1.Snapshot{
		InstanceID: b.instance, WorldID: q.World, SpaceID: q.Space,
		Tick: &page.Tick, SimTimeNS: &page.Now, TopologyVersion: page.TopologyVersion,
		Next: page.Next, TotalEntities: &page.TotalEntities, CountScope: "space", SampledAt: page.SampledAt,
		Entities: make([]v1.Entity, 0, len(page.Entities)),
	}
	for _, e := range page.Entities {
		result.Entities = append(result.Entities, entityView(e))
	}
	return result, nil
}

func (b *Backend) Entity(ctx context.Context, worldID foundation.WorldID, spaceID foundation.SpaceID, id foundation.EntityID) (v1.Detail, error) {
	s, err := b.space(worldID, spaceID)
	if err != nil {
		return v1.Detail{}, err
	}
	e, err := s.InspectEntity(ctx, id)
	if err != nil {
		return v1.Detail{}, normalize(err)
	}
	timers := make([]v1.Timer, 0, len(e.Scheduled))
	for _, t := range e.Scheduled {
		timers = append(timers, v1.Timer{ID: strconv.FormatUint(uint64(t.ID), 10), SimTimeNS: &t.At, Group: t.Group})
	}
	result := v1.Detail{
		Entity: entityView(e.EntityInspection), Components: e.Components, ComponentsOmitted: e.ComponentsOmitted,
		Ghosts: make([]v1.Ghost, 0, len(e.Ghosts)), GhostsOmitted: e.GhostsOmitted, Timers: &timers, TimersOmitted: e.ScheduledOmitted, TimerScope: "local-plan",
	}
	for _, g := range e.Ghosts {
		result.Ghosts = append(result.Ghosts, v1.Ghost{ReplicaCell: g.Cell,
			SourceCell: g.Authority.Cell, Epoch: g.Authority.Epoch, ViewVersion: g.ViewVersion})
	}
	return result, nil
}

func (b *Backend) Diagnostics(ctx context.Context, worldID foundation.WorldID, spaceID foundation.SpaceID) ([]v1.Metric, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s, err := b.space(worldID, spaceID)
	if err != nil {
		return nil, err
	}
	x, err := s.InspectDiagnosticsContext(ctx)
	if err != nil {
		return nil, normalize(err)
	}
	metric := func(name, unit, typ, value string) v1.Metric {
		return v1.Metric{Name: name, Unit: unit, Type: typ, Value: value,
			Scope: string(spaceID), Source: "world.Space", SampledAt: x.SampledAt}
	}
	values := []v1.Metric{
		metric("simulation.tick", "tick", "counter", strconv.FormatUint(uint64(x.Tick), 10)),
		metric("simulation.time", "nanosecond", "gauge", strconv.FormatInt(int64(x.SimTime), 10)),
		metric("entities", "entity", "gauge", strconv.Itoa(x.EntityCount)),
		metric("scheduled.commands", "command", "gauge", strconv.Itoa(x.TimerCount)),
		metric("ghosts", "replica", "gauge", strconv.Itoa(x.GhostCount)),
		metric("observers.open", "cursor", "gauge", strconv.FormatInt(x.OpenObservers, 10)),
	}
	values = processmetrics.Append(values, "hosted-process")
	for i := range values {
		values[i].InstanceID = b.instance
	}
	return b.appendProfileMetrics(ctx, spaceID, values)
}

func entityView(e world.EntityInspection) v1.Entity {
	return v1.Entity{ID: e.ID, Kind: e.Kind, Position: e.Position, Velocity: &e.Velocity,
		Version: e.Version, ViewVersion: e.ViewVersion, SpatialCell: e.SpatialCell,
		AuthorityCell: e.Authority.Cell, Epoch: e.Authority.Epoch}
}

func normalize(err error) error {
	switch {
	case errors.Is(err, entity.ErrNotFound):
		return v1.ErrNotFound
	case errors.Is(err, world.ErrInspectionIndex):
		return v1.ErrUnsupported
	case errors.Is(err, world.ErrInspectionQuery):
		return v1.ErrBadQuery
	case errors.Is(err, spatial.ErrQueryBudget):
		return v1.ErrBudget
	default:
		return err
	}
}
