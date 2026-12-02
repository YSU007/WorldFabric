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

const (
	provedLoadPath        = "/internal/v4/load"
	balanceMinSampleAge   = 10 * time.Second
	balanceMaxSampleAge   = time.Minute
	balanceSampleCadences = 4
	balanceClockSkew      = time.Second
)

type provedLoadReport struct {
	Actor            mesh.Identity
	TopologyRevision int64
	SampledAt        time.Time
	Load             loadReport // Only the Cell is available without a current sample of this layout.
}

func balanceSampleAgeLimit(mode simulation.Mode, intervals mesh.CellCadence) time.Duration {
	cadence := intervals.TickInterval
	if mode == simulation.Hybrid {
		cadence = max(cadence, intervals.HybridEventInterval)
	}
	// Clamp before multiplying, even for very long configured cadences.
	cadence = max(0, min(cadence, balanceMaxSampleAge/balanceSampleCadences))
	return max(balanceMinSampleAge, balanceSampleCadences*cadence)
}

func freshBalanceSample(sampledAt, now time.Time, limit, skew time.Duration) bool {
	age := now.Sub(sampledAt)
	return !sampledAt.IsZero() && age >= -skew && age <= limit+skew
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
	sampledAt := load.Entities.sampledAt
	cadence := n.cadence()
	if load.Entities.topologyRevision != top.revision ||
		!freshBalanceSample(sampledAt, time.Now(), balanceSampleAgeLimit(n.config.SimulationMode, cadence), 0) {
		return proof, nil
	}
	if n.config.SimulationMode == simulation.Hybrid && cadence.HybridEventInterval > 0 {
		// Use the larger last value from either lane. A shared dispatch
		// contributes the same elapsed time to both counters.
		load.TickDuration = max(load.TickDuration, time.Duration(n.load.eventPoll.length.Load()))
		load.TickLag = max(load.TickLag, time.Duration(n.load.eventPoll.lag.Load()))
	}
	proof.SampledAt, proof.Load = sampledAt.UTC(), load
	return proof, nil
}

// Rebalance resumes a sticky balance job or proposes one change from live worker telemetry.
func (n *Node) Rebalance(ctx context.Context) (mesh.Topology, error) {
	if n.config.DurableStickyOwnership && !n.config.DurableStickyBalance {
		return mesh.Topology{}, authority.ErrStickyFixedLayout
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return n.rebalance(ctx, nil)
}

func (n *Node) rebalance(ctx context.Context, balancer *authority.BalanceAuthority) (mesh.Topology, error) {
	if n.store == nil {
		return mesh.Topology{}, ErrPersistentMode
	}
	sticky := n.config.DurableStickyBalance
	if sticky {
		job, found, err := n.store.StickyBalance(ctx)
		if err != nil {
			return mesh.Topology{}, err
		}
		if found {
			return n.resumeStickyBalance(ctx, balancer, job)
		}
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
	loads := make([]balance.Load, 0, len(top.value.Assignments))
	measured := make(map[foundation.CellID]mesh.Member, len(top.value.Assignments))
	var earliestExpiry, newest time.Time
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
			// The current Worker has no fresh sample for this layout.
			return top.value, nil
		}
		limit := balanceSampleAgeLimit(n.config.SimulationMode, n.config.CadenceFor(assignment.Cell))
		expires := observed.SampledAt.Add(limit + balanceClockSkew)
		if earliestExpiry.IsZero() || expires.Before(earliestExpiry) {
			earliestExpiry = expires
		}
		if newest.IsZero() || observed.SampledAt.After(newest) {
			newest = observed.SampledAt
		}
		measured[assignment.Cell] = member
		loads = append(loads, observed.Load.balanceLoad(assignment, top.value.ChangedAt))
	}
	// The oldest sample may have a longer freshness window than a newer
	// sample. All reports must still be live and within the shared clock skew.
	fresh := func(now time.Time) bool {
		return !earliestExpiry.IsZero() && !now.After(earliestExpiry) && !newest.After(now.Add(balanceClockSkew))
	}
	now := time.Now()
	if !fresh(now) {
		return top.value, nil
	}
	policy := balance.DefaultPolicy()
	if n.config.BalancePolicy != nil {
		policy = *n.config.BalancePolicy
	}
	var targets []balance.SplitTarget
	if sticky {
		policy.MaxCells = min(policy.MaxCells, mesh.MaxStickyAssignments)
		if len(top.value.Assignments) < policy.MaxCells {
			targets, err = n.stickyIdleSplitTargets(ctx, top, live)
			if err != nil {
				return mesh.Topology{}, err
			}
		}
	} else {
		targets = n.idleSplitTargets(top, live)
	}
	var plan balance.PlacementPlan
	var ok bool
	if sticky {
		var protectedCell foundation.CellID
		if !n.config.BalanceFailover {
			protectedCell = top.byNode[n.config.BalanceLeader].Cell
		}
		plan, ok, err = policy.PlanWithMeasuredSplitTargets(top.partition, loads, targets, protectedCell, now)
	} else {
		plan, ok, err = policy.PlanWithSplitTargets(top.partition, loads, targets, now)
	}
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
			assignment = mesh.Assignment{Cell: plan.Target.Cell, Node: plan.Target.Node, Zone: plan.Target.Zone}
		}
		assignment.Bounds = cell.Bounds
		request.Assignments = append(request.Assignments, assignment)
	}
	if err := n.checkTopologyAssignments(ctx, request); err != nil {
		return mesh.Topology{}, err
	}
	sourceCell, targetCell := plan.Cell, plan.Other
	participants := []mesh.Member{measured[sourceCell]}
	if plan.Kind == balance.Merge {
		participants = append(participants, measured[targetCell])
		if sticky {
			sourceCell, targetCell = targetCell, sourceCell
			participants[0], participants[1] = participants[1], participants[0]
		}
	} else {
		participants = append(participants, live[plan.Target.Node])
	}
	// Freshness gates new proposals. Once admitted, a staged plan continues
	// using the existing durable topology and member fences.
	now = time.Now()
	if !fresh(now) {
		return top.value, nil
	}
	if sticky {
		return n.store.StartStickyBalance(ctx, balancer, request, sourceCell, targetCell, top.revision, participants)
	}
	return n.store.ApplyMeasuredTopology(ctx, balancer, request, top.revision, participants)
}

func (n *Node) idleSplitTargets(top *meshTopology, members map[foundation.NodeID]mesh.Member) []balance.SplitTarget {
	var available []balance.SplitTarget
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
		available = append(available, balance.SplitTarget{Cell: assignment.Cell, Node: assignment.Node, Zone: assignment.Zone})
	}
	return available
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
