// Package worker adapts one WorldFabric Worker to the Management interface.
package worker

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"runtime/debug"
	"strconv"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/meshnode"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/telemetry"
	"distributed_world_engine/management/internal/processmetrics"
	v1 "distributed_world_engine/management/v1"
)

type Backend struct {
	node           *meshnode.Node
	id             meshnode.InspectionIdentity
	telemetry      *telemetry.Telemetry
	traceCapture   traceCaptureControl
	committedTiles *authority.CommittedTileObserver
}

func New(node *meshnode.Node) *Backend {
	node.EnablePeerInspection()
	return &Backend{node: node, id: node.InspectionIdentity()}
}

func NewWithTraceSupport(node *meshnode.Node, source *telemetry.Telemetry) *Backend {
	b := New(node)
	b.telemetry = source
	return b
}

func engineVersion() string {
	var engineVersion string
	if info, ok := debug.ReadBuildInfo(); ok {
		engineVersion = info.Main.Version
		for _, setting := range info.Settings {
			if setting.Key == "vcs.revision" {
				engineVersion = setting.Value
			}
		}
	}
	return engineVersion
}

// InstanceID is the stable identity of this Management process.
func (b *Backend) InstanceID() string { return b.id.Incarnation }

func (b *Backend) Capabilities(ctx context.Context) (v1.Capabilities, error) {
	top, err := b.node.InspectionTopology(ctx)
	if err != nil {
		return v1.Capabilities{}, inspectError(err)
	}
	out := v1.Capabilities{
		APIVersion: v1.Version, EngineVersion: engineVersion(), WorldID: b.id.World, WorkerID: b.id.Worker,
		InstanceID: b.id.Incarnation, Mode: "mesh", Profile: "unreported",
		Permissions: []string{"inspect", "diagnostics"}, EventTypes: v1.ObservedEventTypes(), Control: []string{},
		Queries: []string{"spaces", "entity", "spatial-page", "worker-filter", v1.ClusterTopologyQuery},
		Diagnostics: []string{"worker.ready", "tick.attempts", "tick.failures", "tick.latest.duration",
			"tick.latest.lag", "rpc.attempts", "replica.bytes", "replica.cache.entries", "worker.real",
			"worker.observer.retained", "worker.observer.references", "worker.observer.regions"},
		Limits: []string{
			"The map shows published Worker projections. Exact entity reads may be newer.",
			"Topology lists active assignments. Health and metrics apply to connected Workers.",
			"Profile identity is configured independently of the Worker.",
		},
	}
	out.Diagnostics = append(out.Diagnostics, processmetrics.Names()...)
	if b.id.Durable {
		out.Mode = "durable-mesh"
		out.Queries = append(out.Queries, "durable-timers", "current-migration", "command-receipt", v1.OperationReceiptQuery, "worker-rpc-observations", v1.WideViewportQuery, v1.ChunkQuery)
		out.Diagnostics = append(out.Diagnostics, "handoff.attempts", "handoff.errors",
			"handoff.outcome.committed", "handoff.outcome.aborted", "worker.active", "worker.pending.timers")
	}
	if b.node.HasBoundaryGhostDiagnostics() {
		out.Queries = append(out.Queries, v1.BoundaryGhostQuery, v1.BoundaryGhostRegionsQuery)
		out.Diagnostics = append(out.Diagnostics, "ghost.boundary.replicas", "ghost.boundary.strips",
			"ghost.boundary.aoi_hits", "ghost.boundary.refresh_errors", "ghost.boundary.payload_bytes", "ghost.boundary.payload_responses")
	}
	if b.ControlEnabled() {
		out.Queries = append(out.Queries, v1.TopologyProgressQuery)
	}
	if b.NodeDrainEnabled() {
		out.Control = append(out.Control, v1.NodeDrainAction)
	}
	if b.node.HasStorageInspection() {
		out.Queries = append(out.Queries, "storage-status")
	}
	if b.node.HasStorageTiming() {
		out.Diagnostics = append(out.Diagnostics, "storage.authority_txn.completed", "storage.authority_txn.backend_errors",
			"storage.authority_txn.total_duration", "storage.authority_txn.latest_duration")
	}
	out.Diagnostics = append(out.Diagnostics, processmetrics.NetworkNames(b.telemetry)...)
	if b.TraceCaptureEnabled() {
		out.Control = append(out.Control, v1.TraceCaptureAction)
	}
	if b.telemetry.ManagementTracesEnabled() {
		out.Queries = append(out.Queries, "trace-query")
	}
	if b.node.HasLifecycleEvents() {
		out.Queries = append(out.Queries, "native-events", "native-event-watch")
		out.EventSources = []foundation.NodeID{b.id.Worker}
		out.EventTypes = append(out.EventTypes,
			runtimeevents.EntityCreated, runtimeevents.EntityDeleted, runtimeevents.EntityChanged, runtimeevents.AuthorityRejected,
			runtimeevents.WorkerStarted, runtimeevents.WorkerStopped,
			runtimeevents.ObserverCreated, runtimeevents.ObserverClosed, runtimeevents.ObserverResynced)
		if b.id.Durable {
			out.Queries = append(out.Queries, v1.TimerEventQuery, v1.OperationEventQuery)
			out.EventTypes = append(out.EventTypes,
				runtimeevents.HandoffStage, runtimeevents.HandoffReadyFailed, runtimeevents.ActivationConfirmed, runtimeevents.ActivationFailed,
				runtimeevents.Recovered, runtimeevents.SpatialChanged,
				runtimeevents.TimerScheduled, runtimeevents.TimerCancelled, runtimeevents.TimerFired, runtimeevents.TimerFailed,
				runtimeevents.CommandAccepted, runtimeevents.CommandCommitted, runtimeevents.CommandReplayed, runtimeevents.CommandRejected,
				runtimeevents.WorldCreated, runtimeevents.WorkerRecovered, runtimeevents.WorkerMembershipLost, runtimeevents.StandbyTakeover)
		}
	}
	if b.node.HasGeometryLifecycle() {
		out.EventTypes = append(out.EventTypes, runtimeevents.GeometryPublished)
	}
	if b.node.HasMotionEntityEvents() {
		out.Queries = append(out.Queries, v1.MotionEntityEventsQuery)
		out.Limits = append(out.Limits, "Exact durable motion events apply to the configured entity IDs.")
	}
	if b.node.HasMotionLifecycle() {
		out.EventTypes = append(out.EventTypes, runtimeevents.TickMotionCommitted)
	}
	if b.node.HasRegionalReplicaEvents() {
		out.Queries = append(out.Queries, "regional-replica-events")
		out.Limits = append(out.Limits, "Exact regional replica events apply to the configured entity IDs.")
	}
	if b.node.HasBoundaryGhostLifecycle() || b.node.HasRegionalReplicaEvents() {
		out.EventTypes = append(out.EventTypes, runtimeevents.GhostCreated, runtimeevents.GhostUpdated, runtimeevents.GhostRemoved)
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
	if depth := b.node.SpatialTileDepth(); depth > 0 {
		space.SpatialTileDepth = depth
		out.Queries = append(out.Queries, v1.WorkerSpatialTilesQuery)
		out.Diagnostics = append(out.Diagnostics, v1.ActiveSpatialTilesMetric)
	}
	if b.committedTiles != nil && spatial.ValidTileGrid(top.Bounds, b.committedTiles.Depth()) {
		space.SpatialTileDepth = max(space.SpatialTileDepth, b.committedTiles.Depth())
		out.Queries = append(out.Queries, v1.CommittedSpatialTilesQuery, v1.AuthoritySpatialTilesQuery, v1.WorldOverviewQuery)
		if v1.SupportsCommittedChunkPopulation(space.Bounds, space.ChunkSize, b.committedTiles.Depth()) {
			space.ChunkPopulation = true
			out.Queries = append(out.Queries, v1.ChunkPopulationQuery)
		}
		if v1.SupportsWorldCellCounts(space.Cells) {
			out.Queries = append(out.Queries, v1.SpatialCellCountsQuery, v1.PositionedTimerPopulationQuery)
		}
		out.Diagnostics = append(out.Diagnostics, v1.ActiveCommittedTilesMetric, v1.CommittedTileCacheHitsMetric,
			v1.CommittedTileCacheMissesMetric, v1.CommittedTileMaterializationDelayMetric, v1.CommittedTileRevisionLagMetric)
		if b.committedTiles.TracksPlannedMoves() {
			out.Queries = append(out.Queries, v1.CommittedSpatialTilePlanMoversQuery)
		}
		if b.committedTiles.TracksDirtyLeaves() {
			out.Diagnostics = append(out.Diagnostics, v1.CommittedTileLastChangedLeavesMetric)
		}
		space.CommittedSpatialTileKinds = b.committedTiles.Kinds()
		if len(space.CommittedSpatialTileKinds) != 0 {
			out.Queries = append(out.Queries, v1.CommittedSpatialTileKindsQuery, v1.CommittedSpatialTileKindCountsQuery)
		}
		nodes := make(map[foundation.NodeID]struct{})
		for _, cell := range space.Cells {
			nodes[cell.Worker] = struct{}{}
			if len(nodes) > v1.MaxSpatialAuthorityCounts {
				break
			}
		}
		if len(nodes) <= v1.MaxSpatialAuthorityCounts {
			out.Queries = append(out.Queries, v1.SpatialAuthorityCountsQuery, v1.SpatialRegionAuthorityCountsQuery, v1.SpatialRegionTimerCountsQuery, v1.CommittedSpatialTileMoversQuery)
		}
		out.Limits = append(out.Limits, "Committed tiles represent one durable storage snapshot. Worker simulation and connectivity are reported separately.")
	}
	out.Spaces = []v1.Space{space}
	return out, nil
}

func (b *Backend) Snapshot(ctx context.Context, q v1.Query) (v1.Snapshot, error) {
	return b.snapshot(ctx, q, false)
}

func (b *Backend) WideViewport(ctx context.Context, q v1.Query) (v1.Snapshot, error) {
	if !b.id.Durable {
		return v1.Snapshot{}, v1.ErrUnsupported
	}
	return b.snapshot(ctx, q, true)
}

func (b *Backend) snapshot(ctx context.Context, q v1.Query, wide bool) (v1.Snapshot, error) {
	if q.World != b.id.World || q.Space != b.id.Space {
		return v1.Snapshot{}, v1.ErrNotFound
	}
	if q.Worker != "" && q.Worker != b.id.Worker {
		return v1.Snapshot{}, v1.ErrUnsupported
	}
	read := b.node.InspectProjection
	if wide {
		read = b.node.InspectWideProjection
	}
	data, err := read(ctx, meshnode.InspectionSelection{Bounds: q.Bounds, Cell: q.Cell,
		AuthorityCell: q.AuthorityCell, Kind: q.Kind, After: q.After, Limit: q.Limit})
	if err != nil {
		return v1.Snapshot{}, inspectError(err)
	}
	out := v1.Snapshot{InstanceID: b.id.Incarnation, WorldID: b.id.World, SpaceID: b.id.Space,
		TopologyVersion: data.TopologyVersion, Next: data.Next, TotalEntities: &data.Count, CountScope: "worker-projection",
		Entities: make([]v1.Entity, 0, len(data.Rows)), SampledAt: data.At}
	if wide {
		out.ProjectionSequence = &data.Sequence
	}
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
			timers = append(timers, v1.Timer{ID: t.ID, At: &t.At, Group: t.Group})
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
		at := m.SampledAt
		if at.IsZero() {
			at = data.At
		}
		out = append(out, v1.Metric{Name: m.Name, Scope: string(b.id.Worker), Unit: m.Unit, Type: m.Type,
			Value: m.Value, Source: "meshnode.worker", SampledAt: at})
	}
	if b.committedTiles != nil {
		stats, err := b.committedTiles.Diagnostics(ctx)
		if err != nil {
			return nil, err
		}
		at := time.Now().UTC()
		metric := func(name, unit, kind, value string, sampledAt time.Time) v1.Metric {
			return v1.Metric{Name: name, Scope: string(b.id.Worker), Unit: unit, Type: kind,
				Value: value, Source: "authority.committed_tiles", SampledAt: sampledAt}
		}
		out = append(out,
			metric(v1.CommittedTileCacheHitsMetric, "query", "counter", strconv.FormatUint(stats.CacheHits, 10), at),
			metric(v1.CommittedTileCacheMissesMetric, "query", "counter", strconv.FormatUint(stats.CacheMisses, 10), at))
		if !stats.SampledAt.IsZero() {
			out = append(out,
				metric(v1.ActiveCommittedTilesMetric, "tile", "gauge", strconv.Itoa(stats.ActiveTiles), stats.SampledAt),
				metric(v1.CommittedTileMaterializationDelayMetric, "nanosecond", "gauge",
					strconv.FormatInt(stats.MaterializationDelay.Nanoseconds(), 10), stats.PublishedAt),
				metric(v1.CommittedTileRevisionLagMetric, "revision", "gauge", strconv.FormatInt(stats.RevisionLag, 10), at))
		}
		if !stats.LastTileChangeAt.IsZero() {
			out = append(out, metric(v1.CommittedTileLastChangedLeavesMetric, "tile", "gauge",
				strconv.Itoa(stats.LastChangedLeaves), stats.LastTileChangeAt))
		}
	}
	out = processmetrics.Append(out, string(b.id.Worker))
	out = processmetrics.AppendNetwork(out, string(b.id.Worker), b.telemetry)
	for i := range out {
		out[i].InstanceID = b.id.Incarnation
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
	return b.OperationReceipt(ctx, worldID, spaceID, id, "", command)
}

func (b *Backend) OperationReceipt(ctx context.Context, worldID foundation.WorldID, spaceID foundation.SpaceID,
	id foundation.EntityID, operation v1.ReceiptOperation, key string,
) (v1.Receipt, error) {
	if worldID != b.id.World || spaceID != b.id.Space {
		return v1.Receipt{}, v1.ErrNotFound
	}
	var prefix string
	switch operation {
	case "":
		prefix = authority.ClientOperationPrefix
	case v1.ReceiptSchedule:
		prefix = authority.ClientSchedulePrefix
	case v1.ReceiptPlan:
		prefix = authority.ClientPlanPrefix
	default:
		return v1.Receipt{}, v1.ErrBadQuery
	}
	data, clusterID, err := b.node.InspectReceipt(ctx, id, prefix, key)
	switch {
	case errors.Is(err, authority.ErrOperationInspectionUnsupported):
		return v1.Receipt{}, v1.ErrUnsupported
	case errors.Is(err, entity.ErrInvalid), errors.Is(err, authority.ErrConflict):
		return v1.Receipt{}, v1.ErrBadQuery
	case err != nil:
		return v1.Receipt{}, inspectError(err)
	}
	out := v1.Receipt{ID: data.ID, Operation: operation, Found: data.Found, Outcome: string(data.Outcome), Owner: data.Owner,
		Epoch: data.Epoch, Revision: data.Revision, Version: data.Version, ViewVersion: data.ViewVersion}
	if data.Found {
		identity := fmt.Sprintf("worldfabric.receipt:%d:%q:%q:%d:%q:%d", clusterID, worldID, spaceID, id, key, data.Revision)
		kind, commandID, operationID := v1.CommandReceiptEventType, key, ""
		if operation != "" {
			identity += ":" + string(operation)
			kind, commandID, operationID = v1.OperationReceiptEventType, "", key
		}
		eventID := sha256.Sum256([]byte(identity))
		out.Event = &v1.ReceiptEvent{
			ControlScope:  v1.ControlScope{InstanceID: b.id.Incarnation, WorldID: worldID, SpaceID: spaceID},
			SchemaVersion: v1.Version, ID: fmt.Sprintf("receipt:%x", eventID),
			Type: kind, EventOrigin: v1.PersistentBusinessEvent,
			EventClass: v1.EventClassBusiness, EntityID: id, CommandID: commandID,
			Operation: operation, OperationID: operationID,
		}
	}
	return out, nil
}
