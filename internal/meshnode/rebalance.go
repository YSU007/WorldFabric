package meshnode

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"distributed_world_engine/engine/balance"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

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
	for _, assignment := range top.value.Assignments {
		member, found := live[assignment.Node]
		if !found || member.Cell != assignment.Cell {
			return mesh.Topology{}, ErrPeerUnavailable
		}
		var observed loadReport
		if member == n.member {
			observed = n.loadReport()
		} else if err := mesh.Call(ctx, n.http, member.Endpoint, "/internal/v3/load", n.config.Secret,
			mesh.Empty{}, &observed); err != nil {
			return mesh.Topology{}, peerCommandError(err)
		}
		if observed.Cell != assignment.Cell {
			return mesh.Topology{}, ErrTopologyChanging
		}
		loads = append(loads, observed.balanceLoad(assignment, top.value.ChangedAt))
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
	return n.applyTopology(ctx, request, balancer)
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
