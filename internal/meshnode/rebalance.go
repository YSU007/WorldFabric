package meshnode

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"distributed_world_engine/engine/balance"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

const provedLoadPath = "/internal/v4/load"

type provedLoadReport struct {
	Actor            mesh.Identity
	TopologyRevision int64
	SampledAt        time.Time
	Load             loadReport // Only the Cell is available before the first sample of this layout.
}

func (n *Node) provedLoad(ctx context.Context) (provedLoadReport, error) {
	if n.store == nil {
		return provedLoadReport{}, ErrPersistentMode
	}
	top, err := n.currentTopology(ctx)
	if err != nil {
		return provedLoadReport{}, err
	}
	if _, err := n.activeAssignment(top); err != nil {
		return provedLoadReport{}, err
	}
	actor := n.identity()
	if err := n.store.CheckMember(ctx, actor); err != nil {
		return provedLoadReport{}, err
	}
	if top.revision <= 0 {
		return provedLoadReport{}, ErrTopologyChanging
	}
	load := n.loadReport()
	proof := provedLoadReport{Actor: actor, TopologyRevision: top.revision, Load: loadReport{Cell: load.Cell}}
	if load.Entities.topologyRevision != top.revision || load.Entities.sampledAt.IsZero() {
		return proof, nil
	}
	if n.config.SimulationMode == simulation.Hybrid && n.config.HybridEventInterval > 0 {
		// Use the larger last value from either lane. A shared dispatch
		// contributes the same elapsed time to both counters.
		load.TickDuration = max(load.TickDuration, time.Duration(n.load.eventPoll.length.Load()))
		load.TickLag = max(load.TickLag, time.Duration(n.load.eventPoll.lag.Load()))
	}
	proof.SampledAt, proof.Load = load.Entities.sampledAt, load
	return proof, nil
}

// Rebalance proposes and applies a single change using live worker telemetry.
func (n *Node) Rebalance(ctx context.Context) (mesh.Topology, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return n.rebalance(ctx, nil)
}

func (n *Node) rebalance(ctx context.Context, balancer *authority.BalanceAuthority) (mesh.Topology, error) {
	if n.store == nil {
		return mesh.Topology{}, ErrPersistentMode
	}
	top, err := n.currentTopology(ctx)
	if err != nil {
		return mesh.Topology{}, err
	}
	members, err := n.store.Members(ctx)
	if err != nil {
		return mesh.Topology{}, err
	}
	live := make(map[foundation.NodeID]mesh.Member, len(members))
	for _, member := range members {
		live[member.Node] = member
	}
	loads := make([]balance.Load, 0, len(top.value.Assignments)+len(n.config.Standby))
	measured := make(map[foundation.CellID]mesh.Member, len(top.value.Assignments))
	for _, assignment := range top.value.Assignments {
		member, found := live[assignment.Node]
		if !found || member.Cell != assignment.Cell {
			return mesh.Topology{}, ErrPeerUnavailable
		}
		var observed provedLoadReport
		if member == n.member {
			observed, err = n.provedLoad(ctx)
		} else {
			err = mesh.Call(ctx, n.http, member.Endpoint, provedLoadPath, n.config.Secret, mesh.Empty{}, &observed)
		}
		if err != nil {
			return mesh.Topology{}, peerCommandError(err)
		}
		if observed.Actor.Node != member.Node || observed.Actor.Incarnation != member.Incarnation ||
			observed.TopologyRevision != top.revision || observed.Load.Cell != assignment.Cell {
			return mesh.Topology{}, ErrTopologyChanging
		}
		if observed.SampledAt.IsZero() {
			// A current Worker can start serving before its first sample for
			// this layout. Defer planning without replaying the old pressure.
			return top.value, nil
		}
		measured[assignment.Cell] = member
		loads = append(loads, observed.Load.balanceLoad(assignment, top.value.ChangedAt))
	}
	idle, available := n.idleCells(top, live)
	for _, cell := range idle {
		loads = append(loads, balance.Load{Cell: cell, Zone: available[cell].Zone})
	}
	policy := balance.DefaultPolicy()
	if n.config.BalancePolicy != nil {
		policy = *n.config.BalancePolicy
	}
	plan, ok, err := policy.Plan(top.partition, loads, idle, time.Now())
	if err != nil || !ok {
		return top.value, err
	}
	var layout []partition.Cell
	switch plan.Kind {
	case balance.Split:
		layout, err = partition.Split(top.partition, plan.Cell, plan.Other, plan.Axis, plan.At)
	case balance.Merge:
		layout, err = partition.Merge(top.partition, plan.Cell, plan.Other)
	default:
		err = fmt.Errorf("unsupported balance operation %s", plan.Kind)
	}
	if err != nil {
		return mesh.Topology{}, err
	}
	request := mesh.TopologyPlan{ExpectedVersion: top.value.Version, Assignments: make([]mesh.Assignment, 0, len(layout))}
	request.ID, err = randomID()
	if err != nil {
		return mesh.Topology{}, err
	}
	for _, cell := range layout {
		assignment, ok := top.byCell[cell.ID]
		if !ok {
			assignment = available[cell.ID]
		}
		assignment.Bounds = cell.Bounds
		request.Assignments = append(request.Assignments, assignment)
	}
	if err := n.checkTopologyAssignments(request); err != nil {
		return mesh.Topology{}, err
	}
	participants := []mesh.Member{measured[plan.Cell]}
	if plan.Kind == balance.Merge {
		participants = append(participants, measured[plan.Other])
	}
	return n.store.ApplyMeasuredTopology(ctx, balancer, request, top.revision, participants)
}

func (n *Node) idleCells(top *meshTopology, members map[foundation.NodeID]mesh.Member) ([]foundation.CellID, map[foundation.CellID]mesh.Assignment) {
	available := make(map[foundation.CellID]mesh.Assignment)
	for node, member := range members {
		if _, active := top.byNode[node]; active {
			continue
		}
		if _, active := top.byCell[member.Cell]; active {
			continue
		}
		assignment, found := configuredAssignment(n.config, node)
		if !found || assignment.Cell != member.Cell {
			continue
		}
		if previous, found := available[assignment.Cell]; !found || node < previous.Node {
			available[assignment.Cell] = assignment
		}
	}
	idle := make([]foundation.CellID, 0, len(available))
	for cell := range available {
		idle = append(idle, cell)
	}
	return idle, available
}

func (sample loadReport) balanceLoad(assignment mesh.Assignment, changedAt time.Time) balance.Load {
	report := balance.Load{
		Cell: assignment.Cell, Zone: assignment.Zone, LastChanged: changedAt,
		TickDuration: sample.TickDuration, TickLag: sample.TickLag, GCPause: sample.GCPause,
		CPU: sample.CPU, MemoryBytes: sample.MemoryBytes, Active: uint64(sample.Entities.Active),
		Real: uint64(sample.Entities.Real), Ghost: uint64(sample.Ghosts),
		Observers: uint64(sample.Observers), AOIPairs: uint64(sample.AOIPairs),
		BytesPerSecond: uint64(sample.BytesPerSec), CrossRPCPerSecond: uint64(sample.CrossRPCPerSec),
		PendingEvents: uint64(sample.Entities.Pending), MailboxBacklog: uint64(sample.Entities.MailboxDepth),
		MigrationCost: float64(sample.Entities.Real) / 1000, NeighborTraffic: sample.NeighborTraffic,
	}
	for _, spatial := range sample.Entities.Histogram {
		if assignment.Bounds.Owns(spatial.Position) {
			report.Histogram = append(report.Histogram, balance.Sample{Position: spatial.Position, Cost: spatial.Cost})
		}
	}
	return report
}

func (n *Node) runBalance(ctx context.Context) {
	ticker := time.NewTicker(n.config.BalanceInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := n.balanceTick(attempt)
			cancel()
			if err != nil && ctx.Err() == nil {
				slog.Debug("rebalance deferred", "node", n.member.Node, "error", err)
			}
		}
	}
}

func (n *Node) balanceTick(ctx context.Context) error {
	var balancer *authority.BalanceAuthority
	if n.config.BalanceFailover {
		var err error
		balancer, err = n.store.TryAcquireBalancer(ctx, n.identity(), n.config.BalanceLeader)
		if err != nil || balancer == nil {
			return err
		}
	}
	_, err := n.rebalance(ctx, balancer)
	return err
}
