package meshnode

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strconv"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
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
	const budget = 8192
	if !q.Bounds.Valid() || q.Limit < 1 || q.Limit > world.MaxInspectionPage {
		return ProjectionInspection{}, world.ErrInspectionQuery
	}
	top, err := n.currentTopology(ctx)
	if err != nil {
		return ProjectionInspection{}, err
	}
	if len(top.value.Assignments) > 512 {
		return ProjectionInspection{}, spatial.ErrQueryBudget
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
	ID string
	At time.Time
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
		out.Timers = append(out.Timers, TimerInspection{timer.ID, timer.At})
	}
	if m := record.Migration; m != nil {
		out.Migration = &MigrationInspection{ID: m.ID, Stage: m.Stage, Source: m.Source.Node, Target: m.Target.Node,
			SourceCell: m.SourceCell, TargetCell: m.TargetCell, SourceEpoch: m.SourceEpoch, TargetEpoch: m.TargetEpoch}
	}
	return out, nil
}

// InspectReceipt returns persisted metadata for exactly one operation key.
func (n *Node) InspectReceipt(ctx context.Context, id foundation.EntityID, operation string) (authority.InspectedReceipt, error) {
	if n.store == nil {
		return authority.InspectedReceipt{}, authority.ErrOperationInspectionUnsupported
	}
	if !validOperationID(operation) {
		return authority.InspectedReceipt{}, entity.ErrInvalid
	}
	evidence, err := n.store.InspectReceipts(ctx, []authority.ReceiptSelection{{Entity: id, ID: durableCommandPrefix + operation}})
	if err != nil {
		return authority.InspectedReceipt{}, err
	}
	result := evidence.Receipts[0].InspectedReceipt
	result.ID = operation
	return result, nil
}

type DiagnosticValue struct {
	Name string
	Unit string
	Type string
	// Decimal text preserves the full counter range.
	Value string
}

type WorkerDiagnostics struct {
	At     time.Time
	Values []DiagnosticValue
}

// InspectDiagnostics reads the same counters as the Prometheus exporter and
// probes the existing readiness path. A missing tick or cost sample is omitted.
func (n *Node) InspectDiagnostics(ctx context.Context) WorkerDiagnostics {
	ready := false
	if n.store != nil {
		ready = n.loaded.Load() && n.store.CheckMember(ctx, n.identity()) == nil
	} else {
		ready = n.ready(ctx) == nil
	}
	c := &n.load
	motion, _, _ := c.cadenceSnapshot()
	count := strconv.FormatUint
	duration := func(ns int64) string { return strconv.FormatFloat(time.Duration(ns).Seconds(), 'g', -1, 64) }
	readyValue := "0"
	if ready {
		readyValue = "1"
	}
	values := []DiagnosticValue{
		{"worker.ready", "boolean", "gauge", readyValue},
		{"tick.attempts", "tick", "counter", count(motion.attempts, 10)},
		{"tick.failures", "tick", "counter", count(motion.failures, 10)},
		{"rpc.attempts", "call", "counter", count(c.crossCalls.Load(), 10)},
		{"replica.bytes", "byte", "counter", count(c.wireBytes.Load(), 10)},
		{"replica.cache.entries", "replica", "gauge", strconv.Itoa(n.cache.ReplicaCount())},
	}
	if motion.attempts > 0 {
		values = append(values,
			DiagnosticValue{"tick.latest.duration", "second", "gauge", duration(c.movementTick.length.Load())},
			DiagnosticValue{"tick.latest.lag", "second", "gauge", duration(c.movementTick.lag.Load())})
	}
	if n.store != nil {
		values = append(values,
			DiagnosticValue{"handoff.attempts", "handoff", "counter", count(c.handoffs.Load(), 10)},
			DiagnosticValue{"handoff.errors", "handoff", "counter", count(c.handoffFailures.Load(), 10)})
	}
	if cost := c.entities.Load(); cost != nil {
		values = append(values,
			DiagnosticValue{"worker.real", "entity", "gauge", strconv.Itoa(cost.Real)},
			DiagnosticValue{"worker.active", "entity", "gauge", strconv.Itoa(cost.Active)},
			DiagnosticValue{"worker.pending.timers", "timer", "gauge", strconv.Itoa(cost.Pending)})
	} else if n.store == nil {
		values = append(values, DiagnosticValue{"worker.real", "entity", "gauge", strconv.FormatInt(c.localReal.Load(), 10)})
	}
	return WorkerDiagnostics{At: time.Now().UTC(), Values: values}
}

func (n *Node) InspectionTopology(ctx context.Context) (mesh.Topology, error) {
	top, err := n.currentTopology(ctx)
	if err != nil {
		return mesh.Topology{}, err
	}
	if len(top.value.Assignments) > 512 {
		return mesh.Topology{}, spatial.ErrQueryBudget
	}
	out := top.value
	out.Assignments = slices.Clone(out.Assignments)
	out.MotionBarriers = nil
	return out, nil
}
