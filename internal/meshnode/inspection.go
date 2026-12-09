package meshnode

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/protocol/mesh"
)

type InspectionIdentity struct {
	World       foundation.WorldID
	Space       foundation.SpaceID
	Worker      foundation.NodeID
	Incarnation string
	ChunkSize   float64
	Cadence     string
	Durable     bool
}

// InspectionIdentity includes the scope and incarnation of this node.
func (n *Node) InspectionIdentity() InspectionIdentity {
	return InspectionIdentity{
		World: n.config.World, Space: n.config.Space, Worker: n.member.Node,
		Incarnation: n.member.Incarnation, ChunkSize: n.config.ChunkSize,
		Cadence: string(n.config.SimulationMode), Durable: n.store != nil,
	}
}

// EnableLifecycleEvents activates bounded canonical transition diagnostics.
func (n *Node) EnableLifecycleEvents() {
	if n.store == nil {
		return
	}
	events := n.store.EnableLifecycleEvents()
	if initial := n.store.TakeInitialTopologyCommit(); initial != nil {
		events.Publish(runtimeevents.Event{Type: runtimeevents.WorldCreated, At: initial.At, Actor: n.member.Node,
			TopologyVersion: initial.Version, Revision: initial.Revision, Reason: "durable_topology_initialized"})
	}
}

func (n *Node) HasBoundaryGhostDiagnostics() bool {
	return n.boundaryGhosts != nil
}

func (n *Node) HasBoundaryGhostLifecycle() bool {
	return n.HasBoundaryGhostDiagnostics() && n.HasLifecycleEvents()
}

func (n *Node) HasGeometryLifecycle() bool {
	return n.store != nil && n.HasLifecycleEvents() && (!n.config.DurableStickyOwnership || n.config.DurableStickyGeometry)
}

func (n *Node) HasLifecycleEvents() bool {
	return n.lifecycleJournal() != nil
}

func (n *Node) InspectLifecycleEvents(after runtimeevents.Cursor, limit int, filter runtimeevents.Filter, commandID string) runtimeevents.Page {
	if commandID != "" {
		filter.OperationID = durableCommandPrefix + commandID
	}
	journal := n.lifecycleJournal()
	if journal == nil {
		return runtimeevents.Page{}
	}
	page := journal.Read(after, limit, filter)
	if n.store == nil {
		for i := range page.Events {
			event := &page.Events[i]
			switch event.Type {
			case runtimeevents.EntityCreated, runtimeevents.EntityDeleted, runtimeevents.EntityChanged:
				event.Actor, event.Owner = n.member.Node, n.member.Node
			}
		}
	}
	return page
}

// InspectionCommandID maps a persisted command key to its original public
// CommandID. Other operation types have no CommandID.
func InspectionCommandID(operationKey string) string {
	if id, found := strings.CutPrefix(operationKey, durableCommandPrefix); found {
		return id
	}
	return ""
}

type InspectionSelection struct {
	Bounds        foundation.Bounds
	Cell          foundation.CellID
	AuthorityCell foundation.CellID
	Kind          string
	After         foundation.EntityID
	Limit         int
}

type InspectedProjection struct {
	Replica     ghost.Replica
	SpatialCell foundation.CellID
}

type ProjectionInspection struct {
	Sequence        uint64
	TopologyVersion uint64
	Rows            []InspectedProjection
	Count           int
	Next            foundation.EntityID
	At              time.Time
}

// InspectProjection reads the public authoritative projections published by
// this Worker. Durable state can be ahead of publication for an individual
// entity. Exact inspection uses the underlying authoritative record.
func (n *Node) InspectProjection(ctx context.Context, q InspectionSelection) (ProjectionInspection, error) {
	return n.inspectProjection(ctx, q, world.MaxInspectionPage, 8192)
}

// InspectWideProjection captures one published Worker view with a larger
// work budget while retaining the same membership and topology fences.
func (n *Node) InspectWideProjection(ctx context.Context, q InspectionSelection) (ProjectionInspection, error) {
	if q.After != 0 {
		return ProjectionInspection{}, world.ErrInspectionQuery
	}
	return n.inspectProjection(ctx, q, world.MaxWideViewport, 32_768)
}

func (n *Node) inspectProjection(ctx context.Context, q InspectionSelection, limit, budget int) (ProjectionInspection, error) {
	if !q.Bounds.Valid() || q.Limit < 1 || q.Limit > limit {
		return ProjectionInspection{}, world.ErrInspectionQuery
	}
	top, err := n.currentTopology(ctx)
	if err != nil {
		return ProjectionInspection{}, err
	}
	if len(top.value.Assignments) > 512 {
		return ProjectionInspection{}, spatial.ErrQueryBudget
	}
	if _, assigned := top.byNode[n.member.Node]; !assigned && n.store != nil {
		// A merge can remove a live Worker from the canonical assignments.
		// Its old feed is no longer authoritative for this topology.
		if err := n.store.CheckMember(ctx, n.identity()); err != nil {
			return ProjectionInspection{}, err
		}
		if n.topology.Load() != top {
			return ProjectionInspection{}, ErrTopologyChanging
		}
		return ProjectionInspection{TopologyVersion: top.value.Version, At: time.Now().UTC()}, nil
	}
	if _, err := n.activeAssignment(top); err != nil {
		return ProjectionInspection{}, err
	}
	if n.store != nil {
		if !n.loaded.Load() || n.projectedTopology.Load() < top.revision {
			return ProjectionInspection{}, errNotReady
		}
		if err := n.store.CheckMember(ctx, n.identity()); err != nil {
			return ProjectionInspection{}, err
		}
	}
	out := ProjectionInspection{Rows: make([]InspectedProjection, 0, q.Limit), TopologyVersion: top.value.Version}
	candidates := make([]ghost.Replica, 0, q.Limit)
	out.Sequence, out.Count, err = n.feed.Inspect(ctx, q.Bounds, budget, func(replica ghost.Replica) {
		view := replica.View
		if view.ID <= q.After || q.Kind != "" && q.Kind != view.Kind || q.AuthorityCell != "" && q.AuthorityCell != replica.Owner {
			return
		}
		candidates = append(candidates, replica)
	})
	if err != nil {
		return ProjectionInspection{}, err
	}
	for _, replica := range candidates {
		if err := ctx.Err(); err != nil {
			return ProjectionInspection{}, err
		}
		cell, found := top.partition.Locate(replica.View.Position)
		if found && (q.Cell == "" || cell == q.Cell) {
			out.Rows = append(out.Rows, InspectedProjection{Replica: replica, SpatialCell: cell})
		}
	}
	if n.topology.Load() != top || n.store != nil && n.projectedTopology.Load() != top.revision {
		return ProjectionInspection{}, ErrTopologyChanging
	}
	slices.SortFunc(out.Rows, func(a, b InspectedProjection) int { return cmp.Compare(a.Replica.View.ID, b.Replica.View.ID) })
	if len(out.Rows) > q.Limit {
		out.Next = out.Rows[q.Limit-1].Replica.View.ID
		out.Rows = out.Rows[:q.Limit]
	}
	out.At = time.Now().UTC()
	return out, nil
}

type TimerInspection struct {
	ID    string
	Group string
	At    time.Time
}

type MigrationInspection struct {
	ID          string
	Stage       authority.Stage
	Source      foundation.NodeID
	Target      foundation.NodeID
	SourceCell  foundation.CellID
	TargetCell  foundation.CellID
	SourceEpoch foundation.Epoch
	TargetEpoch foundation.Epoch
}

type WorkerEntityInspection struct {
	Entity        world.EntityDetail
	Worker        foundation.NodeID
	Timers        []TimerInspection
	TimersOmitted bool
	Migration     *MigrationInspection
}

func (n *Node) InspectEntity(ctx context.Context, id foundation.EntityID) (WorkerEntityInspection, error) {
	if n.store == nil {
		detail, err := n.space.InspectEntity(ctx, id)
		return WorkerEntityInspection{Entity: detail, Worker: n.member.Node}, err
	}
	record, placement, err := n.store.GetActivePlacement(ctx, id)
	if errors.Is(err, authority.ErrNotFound) || err == nil && record.Deleted {
		return WorkerEntityInspection{}, entity.ErrNotFound
	}
	if err != nil {
		return WorkerEntityInspection{}, err
	}
	e := record.State
	components, omitted := e.InspectPublicComponents(128, 256<<10)
	out := WorkerEntityInspection{
		Worker: record.Authority.Node, Entity: world.EntityDetail{
			EntityInspection: world.EntityInspection{ID: e.ID, Kind: e.Kind, Position: e.Position, Velocity: e.Velocity,
				Version: e.Version, ViewVersion: e.ViewVersion, SpatialCell: placement.Cell,
				Authority: world.Authority{Cell: record.Authority.Cell, Epoch: record.Authority.Epoch}},
			Components: components, ComponentsOmitted: omitted,
		},
		Timers: make([]TimerInspection, 0, min(len(record.Timers), 128)), TimersOmitted: len(record.Timers) > 128,
	}
	for _, timer := range record.Timers[:min(len(record.Timers), 128)] {
		out.Timers = append(out.Timers, TimerInspection{ID: timer.ID, Group: timer.Group, At: timer.At})
	}
	if m := record.Migration; m != nil {
		out.Migration = &MigrationInspection{ID: m.ID, Stage: m.Stage, Source: m.Source.Node, Target: m.Target.Node,
			SourceCell: m.SourceCell, TargetCell: m.TargetCell, SourceEpoch: m.SourceEpoch, TargetEpoch: m.TargetEpoch}
	}
	return out, nil
}

// InspectReceipt returns persisted metadata for exactly one operation key.
func (n *Node) InspectReceipt(ctx context.Context, id foundation.EntityID, prefix, operation string) (authority.InspectedReceipt, uint64, error) {
	if n.store == nil {
		return authority.InspectedReceipt{}, 0, authority.ErrOperationInspectionUnsupported
	}
	if !validOperationID(operation) {
		return authority.InspectedReceipt{}, 0, entity.ErrInvalid
	}
	switch prefix {
	case durableCommandPrefix, authority.ClientSchedulePrefix, authority.ClientPlanPrefix:
	default:
		return authority.InspectedReceipt{}, 0, entity.ErrInvalid
	}
	evidence, err := n.store.InspectReceipts(ctx, []authority.ReceiptSelection{{Entity: id, ID: prefix + operation}})
	if err != nil {
		return authority.InspectedReceipt{}, 0, err
	}
	result := evidence.Receipts[0].InspectedReceipt
	result.ID = operation
	return result, evidence.ClusterID, nil
}

type DiagnosticValue struct {
	Name string
	Unit string
	Type string
	// Decimal text preserves the full counter range.
	Value     string
	SampledAt time.Time
}

type WorkerDiagnostics struct {
	At     time.Time
	Values []DiagnosticValue
}

// InspectDiagnostics reads the same counters as the Prometheus exporter.
// A missing tick or cost sample is omitted.
func (n *Node) InspectDiagnostics(ctx context.Context) WorkerDiagnostics {
	ready := false
	if n.store != nil {
		ready = n.loaded.Load() && n.store.CheckMember(ctx, n.identity()) == nil
	} else {
		ready = n.ready(ctx) == nil
	}
	c := &n.load
	motion, tick := c.movementDiagnostics()
	count := strconv.FormatUint
	duration := func(value time.Duration) string { return strconv.FormatFloat(value.Seconds(), 'g', -1, 64) }
	value := func(name, unit, kind, text string) DiagnosticValue {
		return DiagnosticValue{Name: name, Unit: unit, Type: kind, Value: text}
	}
	regions, refs, observers := 0, 0, 0
	if retained := n.observed.Load(); retained != nil {
		regions, refs, observers = retained.HeldRegions()
	}
	readyValue := "0"
	if ready {
		readyValue = "1"
	}
	values := []DiagnosticValue{
		value("worker.ready", "boolean", "gauge", readyValue),
		value("tick.attempts", "tick", "counter", count(motion.attempts, 10)),
		value("tick.failures", "tick", "counter", count(motion.failures, 10)),
		value("rpc.attempts", "call", "counter", count(c.crossCalls.Load(), 10)),
		value("replica.bytes", "byte", "counter", count(c.wireBytes.Load(), 10)),
		value("replica.cache.entries", "replica", "gauge", strconv.Itoa(n.cache.ReplicaCount())),
		value("worker.observer.retained", "observer", "gauge", strconv.Itoa(observers)),
		value("worker.observer.references", "reference", "gauge", strconv.Itoa(refs)),
		value("worker.observer.regions", "region", "gauge", strconv.Itoa(regions)),
	}
	top := n.topology.Load()
	if ready && top != nil && top.value.Bounds == n.config.Bounds && n.config.SpatialTileDepth > 0 &&
		(n.store == nil || n.projectedTopology.Load() == top.revision) {
		if active, sampledAt, ok := n.feed.ActiveSpatialTiles(ctx); ok && top == n.topology.Load() &&
			(n.store == nil || n.projectedTopology.Load() == top.revision) {
			values = append(values, DiagnosticValue{Name: "spatial.tiles.active", Unit: "tile", Type: "gauge",
				Value: strconv.Itoa(active), SampledAt: sampledAt})
		}
	}
	if !tick.completedAt.IsZero() {
		at := tick.completedAt.UTC()
		values = append(values,
			DiagnosticValue{Name: "tick.latest.duration", Unit: "second", Type: "gauge", Value: duration(tick.length), SampledAt: at},
			DiagnosticValue{Name: "tick.latest.lag", Unit: "second", Type: "gauge", Value: duration(tick.lag), SampledAt: at})
	}
	if n.store != nil {
		committed, aborted := n.store.HandoffOutcomeCounts()
		values = append(values,
			value("handoff.outcome.committed", "handoff", "counter", count(committed, 10)),
			value("handoff.outcome.aborted", "handoff", "counter", count(aborted, 10)),
			value("handoff.attempts", "handoff", "counter", count(c.handoffs.Load(), 10)),
			value("handoff.errors", "handoff", "counter", count(c.handoffFailures.Load(), 10)))
	}
	if b := n.boundaryGhosts; b != nil {
		bytes, responses := b.traffic.sample()
		values = append(values,
			value("ghost.boundary.payload_bytes", "byte", "counter", count(bytes, 10)),
			value("ghost.boundary.payload_responses", "response", "counter", count(responses, 10)))
		values = append(values, value("ghost.boundary.aoi_hits", "contribution", "counter", count(b.hits.Load(), 10)),
			value("ghost.boundary.refresh_errors", "refresh", "counter", count(b.failed.Load(), 10)))
		if snapshot := b.current.Load(); snapshot != nil {
			strips, replicas := snapshot.counts()
			values = append(values,
				DiagnosticValue{Name: "ghost.boundary.replicas", Unit: "replica", Type: "gauge",
					Value: strconv.Itoa(replicas), SampledAt: snapshot.sampledAt},
				DiagnosticValue{Name: "ghost.boundary.strips", Unit: "strip", Type: "gauge",
					Value: strconv.Itoa(strips), SampledAt: snapshot.sampledAt})
		}
	}
	if cost := c.entities.Load(); cost != nil {
		at := cost.sampledAt.UTC()
		values = append(values,
			DiagnosticValue{Name: "worker.real", Unit: "entity", Type: "gauge", Value: strconv.Itoa(cost.Real), SampledAt: at},
			DiagnosticValue{Name: "worker.active", Unit: "entity", Type: "gauge", Value: strconv.Itoa(cost.Active), SampledAt: at},
			DiagnosticValue{Name: "worker.pending.timers", Unit: "timer", Type: "gauge", Value: strconv.Itoa(cost.Pending), SampledAt: at})
	} else if n.store == nil {
		values = append(values, value("worker.real", "entity", "gauge", strconv.FormatInt(c.localReal.Load(), 10)))
	}
	if timing, enabled := n.store.StorageTiming(); enabled {
		values = append(values,
			value("storage.authority_txn.completed", "transaction", "counter", count(timing.Completed, 10)),
			value("storage.authority_txn.backend_errors", "transaction", "counter", count(timing.Failed, 10)),
			value("storage.authority_txn.total_duration", "nanosecond", "counter", count(timing.ElapsedNS, 10)))
		if timing.Completed != 0 {
			values = append(values, value("storage.authority_txn.latest_duration", "nanosecond", "gauge", count(timing.LatestNS, 10)))
		}
	}
	return WorkerDiagnostics{At: time.Now().UTC(), Values: values}
}

type AuthorityCountSample struct {
	Entities  int
	SampledAt time.Time
}

type TopologyInspection struct {
	Topology             mesh.Topology
	Standby              bool
	Ready                bool
	Authority            *AuthorityCountSample
	RecoveredAuthorityAt *time.Time
	RecentPeers          []PeerAcknowledgment
}

// InspectTopologyStatus samples routing, membership and projection readiness
// without hydrating or activating authority through the management listener.
func (n *Node) InspectTopologyStatus(ctx context.Context) (TopologyInspection, error) {
	out := TopologyInspection{Standby: n.configuredStandby(), RecentPeers: n.inspectRecentPeers()}
	top, err := n.currentTopology(ctx)
	if err != nil {
		return out, err
	}
	_, assigned := top.byNode[n.member.Node]
	out.Standby = out.Standby && !assigned
	out.Topology, err = copyInspectionTopology(top)
	if err != nil {
		return out, err
	}
	if n.store == nil {
		out.Ready = n.ready(ctx) == nil
		return out, nil
	}
	if n.store.CheckMember(ctx, n.identity()) != nil {
		return out, nil
	}
	if out.Standby {
		out.Ready = true
		return out, nil
	}
	_, err = n.activeAssignment(top)
	out.Ready = err == nil && n.projectedTopology.Load() >= top.revision && (n.loaded.Load() || n.configuredStandby())
	out.RecoveredAuthorityAt = n.authorityRecovery.Load()
	if sample := n.load.entities.Load(); out.Ready && sample != nil && sample.topologyRevision == top.revision && !sample.sampledAt.IsZero() {
		out.Authority = &AuthorityCountSample{Entities: sample.Real, SampledAt: sample.sampledAt.UTC()}
	}
	return out, nil
}

func (n *Node) InspectionTopology(ctx context.Context) (mesh.Topology, error) {
	top, err := n.currentTopology(ctx)
	if err != nil {
		return mesh.Topology{}, err
	}
	return copyInspectionTopology(top)
}

func copyInspectionTopology(top *meshTopology) (mesh.Topology, error) {
	if len(top.value.Assignments) > 512 {
		return mesh.Topology{}, spatial.ErrQueryBudget
	}
	out := top.value
	out.Assignments = slices.Clone(out.Assignments)
	out.MotionBarriers = nil
	return out, nil
}

func (n *Node) EnableStorageTiming() {
	if n.store != nil {
		n.store.EnableStorageTiming()
	}
}

func (n *Node) HasStorageTiming() bool {
	_, enabled := n.store.StorageTiming()
	return enabled
}

func (n *Node) HasStorageInspection() bool {
	return n.storageClient != nil
}

func (n *Node) InspectStorage(ctx context.Context) (authoritykv.EndpointInspection, error) {
	if n.storageClient == nil {
		return authoritykv.EndpointInspection{}, authority.ErrOperationInspectionUnsupported
	}
	return n.storageClient.InspectEndpoints(ctx)
}
