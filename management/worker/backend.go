// Package worker adapts one WorldFabric Worker to the Management interface.
package worker

import (
	"context"
	"errors"
	"runtime/debug"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/meshnode"
	v1 "distributed_world_engine/management/v1"
)

type Backend struct {
	node *meshnode.Node
	id   meshnode.InspectionIdentity
}

func New(node *meshnode.Node) *Backend {
	return &Backend{node: node, id: node.InspectionIdentity()}
}

func (b *Backend) Capabilities(ctx context.Context) (v1.Capabilities, error) {
	top, err := b.node.InspectionTopology(ctx)
	if err != nil {
		return v1.Capabilities{}, inspectError(err)
	}
	var engineVersion string
	if info, ok := debug.ReadBuildInfo(); ok {
		engineVersion = info.Main.Version
		for _, setting := range info.Settings {
			if setting.Key == "vcs.revision" {
				engineVersion = setting.Value
			}
		}
	}
	out := v1.Capabilities{
		APIVersion: v1.Version, EngineVersion: engineVersion, WorldID: b.id.World, WorkerID: b.id.Worker,
		InstanceID: b.id.Incarnation, Mode: "mesh", Profile: "unreported",
		Permissions: []string{"inspect", "diagnostics"}, EventTypes: v1.ObservedEventTypes(), Control: []string{},
		Queries: []string{"spaces", "entity", "spatial-page", "worker-filter"},
		Diagnostics: []string{"worker.ready", "tick.attempts", "tick.failures", "tick.latest.duration",
			"tick.latest.lag", "rpc.attempts", "replica.bytes", "replica.cache.entries", "worker.real"},
		Limits: []string{
			"The map shows published Worker projections. Exact entity reads may be newer.",
			"Topology lists active assignments. Health and metrics apply to connected Workers.",
			"Profile identity is configured independently of the Worker.",
		},
	}
	if b.id.Durable {
		out.Mode = "durable-mesh"
		out.Queries = append(out.Queries, "durable-timers", "current-migration", "command-receipt")
		out.Diagnostics = append(out.Diagnostics, "handoff.attempts", "handoff.errors", "worker.active", "worker.pending.timers")
	}
	cadence := b.id.Cadence
	if cadence == "" {
		cadence = "fixed_tick"
	}
	space := v1.Space{ID: b.id.Space, Bounds: top.Bounds, ChunkSize: b.id.ChunkSize, Cadence: cadence,
		TopologyVersion: top.Version, Cells: make([]v1.Cell, 0, len(top.Assignments)),
		Layers: []string{"entities", "cells", "chunks", "workers", "authority"}}
	for _, a := range top.Assignments {
		space.Cells = append(space.Cells, v1.Cell{ID: a.Cell, Worker: a.Node, Bounds: a.Bounds})
	}
	if b.id.Durable {
		space.Layers = append(space.Layers, "timers")
	}
	out.Spaces = []v1.Space{space}
	return out, nil
}

func (b *Backend) Snapshot(ctx context.Context, q v1.Query) (v1.Snapshot, error) {
	if q.World != b.id.World || q.Space != b.id.Space {
		return v1.Snapshot{}, v1.ErrNotFound
	}
	if q.Worker != "" && q.Worker != b.id.Worker {
		return v1.Snapshot{}, v1.ErrUnsupported
	}
	data, err := b.node.InspectProjection(ctx, meshnode.InspectionSelection{Bounds: q.Bounds, Cell: q.Cell,
		AuthorityCell: q.AuthorityCell, Kind: q.Kind, After: q.After, Limit: q.Limit})
	if err != nil {
		return v1.Snapshot{}, inspectError(err)
	}
	out := v1.Snapshot{InstanceID: b.id.Incarnation, WorldID: b.id.World, SpaceID: b.id.Space,
		TopologyVersion: data.TopologyVersion, Next: data.Next, TotalEntities: &data.Count, CountScope: "worker-projection",
		Entities: make([]v1.Entity, 0, len(data.Rows)), SampledAt: data.At}
	for _, row := range data.Rows {
		replica := row.Replica
		out.Entities = append(out.Entities, v1.Entity{
			ID: replica.View.ID, Kind: replica.View.Kind, Position: replica.View.Position, ViewVersion: replica.View.Version,
			SpatialCell: row.SpatialCell, AuthorityCell: replica.Owner, AuthorityWorker: b.id.Worker, Epoch: replica.Epoch,
		})
	}
	return out, nil
}

func (b *Backend) Entity(ctx context.Context, worldID foundation.WorldID, spaceID foundation.SpaceID, id foundation.EntityID) (v1.Detail, error) {
	if worldID != b.id.World || spaceID != b.id.Space {
		return v1.Detail{}, v1.ErrNotFound
	}
	data, err := b.node.InspectEntity(ctx, id)
	if err != nil {
		return v1.Detail{}, inspectError(err)
	}
	e := data.Entity
	out := v1.Detail{
		Entity: v1.Entity{ID: e.ID, Kind: e.Kind, Position: e.Position, Velocity: &e.Velocity, Version: e.Version,
			ViewVersion: e.ViewVersion, SpatialCell: e.SpatialCell, AuthorityCell: e.Authority.Cell,
			AuthorityWorker: data.Worker, Epoch: e.Authority.Epoch},
		Components: e.Components, ComponentsOmitted: e.ComponentsOmitted, Ghosts: []v1.Ghost{}, GhostsUnavailable: true,
		TimersOmitted: data.TimersOmitted,
	}
	if b.id.Durable {
		timers := make([]v1.Timer, 0, len(data.Timers))
		for _, t := range data.Timers {
			timers = append(timers, v1.Timer{ID: t.ID, At: &t.At})
		}
		out.Timers, out.TimerScope = &timers, "durable"
	}
	if m := data.Migration; m != nil {
		out.Migration = &v1.Migration{ID: m.ID, Stage: string(m.Stage), Source: m.Source, Target: m.Target,
			SourceCell: m.SourceCell, TargetCell: m.TargetCell, SourceEpoch: m.SourceEpoch, TargetEpoch: m.TargetEpoch}
	}
	return out, nil
}

func (b *Backend) Diagnostics(ctx context.Context, worldID foundation.WorldID, spaceID foundation.SpaceID) ([]v1.Metric, error) {
	if worldID != b.id.World || spaceID != b.id.Space {
		return nil, v1.ErrNotFound
	}
	data := b.node.InspectDiagnostics(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := make([]v1.Metric, 0, len(data.Values))
	for _, m := range data.Values {
		out = append(out, v1.Metric{Name: m.Name, Scope: string(b.id.Worker), Unit: m.Unit, Type: m.Type,
			Value: m.Value, Source: "meshnode.worker", SampledAt: data.At})
	}
	return out, nil
}

func inspectError(err error) error {
	switch {
	case errors.Is(err, entity.ErrNotFound):
		return v1.ErrNotFound
	case errors.Is(err, spatial.ErrQueryBudget):
		return v1.ErrBudget
	case errors.Is(err, world.ErrInspectionQuery):
		return v1.ErrBadQuery
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return err
	default:
		return v1.ErrUnavailable
	}
}

func (b *Backend) Receipt(ctx context.Context, worldID foundation.WorldID, spaceID foundation.SpaceID,
	id foundation.EntityID, command string,
) (v1.Receipt, error) {
	if worldID != b.id.World || spaceID != b.id.Space {
		return v1.Receipt{}, v1.ErrNotFound
	}
	data, err := b.node.InspectReceipt(ctx, id, command)
	switch {
	case errors.Is(err, authority.ErrOperationInspectionUnsupported):
		return v1.Receipt{}, v1.ErrUnsupported
	case errors.Is(err, entity.ErrInvalid), errors.Is(err, authority.ErrConflict):
		return v1.Receipt{}, v1.ErrBadQuery
	case err != nil:
		return v1.Receipt{}, inspectError(err)
	}
	return v1.Receipt{ID: data.ID, Found: data.Found, Outcome: string(data.Outcome), Owner: data.Owner,
		Epoch: data.Epoch, Revision: data.Revision, Version: data.Version, ViewVersion: data.ViewVersion}, nil
}
