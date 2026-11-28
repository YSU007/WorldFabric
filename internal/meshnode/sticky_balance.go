package meshnode

import (
	"context"
	"errors"

	"distributed_world_engine/engine/balance"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

const stickyBalanceItemsPerTick = 8

func (n *Node) stickyIdleSplitTargets(ctx context.Context, top *meshTopology, members map[foundation.NodeID]mesh.Member) ([]balance.SplitTarget, error) {
	var available []balance.SplitTarget
	for node, member := range members {
		if _, active := top.byNode[node]; active {
			continue
		}
		if _, active := top.byCell[member.Cell]; active {
			continue
		}
		admission, err := n.store.NodeAdmission(ctx, node)
		if errors.Is(err, authority.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if admission.Retired || admission.Cell != member.Cell {
			continue
		}
		exact, err := n.store.Member(ctx, node)
		if errors.Is(err, authority.ErrNoMember) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if exact == member {
			available = append(available, balance.SplitTarget{Cell: admission.Cell, Node: admission.Node, Zone: admission.Zone})
		}
	}
	return available, nil
}

func (n *Node) resumeStickyBalance(ctx context.Context, token *authority.BalanceAuthority, job authority.StickyBalanceProgress) (mesh.Topology, error) {
	var result mesh.Topology
	for step := 0; step < stickyBalanceItemsPerTick; step++ {
		current, err := n.currentTopology(ctx)
		if err != nil {
			return result, err
		}
		result = current.value
		if current.value.Version < job.TopologyVersion {
			return result, ErrTopologyChanging
		}
		if current.value.Version > job.TopologyVersion {
			return n.store.ContinueStickyBalance(ctx, token, job, 0, true)
		}
		id, found, err := n.store.StickyBalanceItem(ctx, job)
		if err != nil {
			return result, err
		}
		if !found {
			return n.store.ContinueStickyBalance(ctx, token, job, 0, true)
		}
		next, err := n.stickyBalanceItem(ctx, job, id)
		if err != nil {
			return result, err
		}
		result, err = n.store.ContinueStickyBalance(ctx, token, job, next, false)
		if err != nil || next == job.Cursor || step+1 == stickyBalanceItemsPerTick {
			return result, err
		}
		nextJob, pending, err := n.store.StickyBalance(ctx)
		if err != nil || !pending || nextJob.Plan.ID != job.Plan.ID {
			return result, err
		}
		job = nextJob
	}
	return result, nil
}

func (n *Node) stickyBalanceItem(ctx context.Context, job authority.StickyBalanceProgress, id foundation.EntityID) (foundation.EntityID, error) {
	record, err := n.store.GetActive(ctx, id)
	if errors.Is(err, authority.ErrNotFound) {
		return id, nil
	}
	if err != nil {
		return 0, err
	}
	if record.Deleted || record.Authority.Node != job.Source.Node || record.Authority.Cell != job.Source.Cell ||
		(job.Split && !job.Target.Bounds.Owns(record.State.Position)) {
		return id, nil
	}

	request := mesh.AuthorityOffloadRequest{
		MigrationID: authority.StickyBalanceMigrationID(job.Revision, id),
		Entity:      id,
		SourceEpoch: record.Authority.Epoch,
		TargetNode:  job.Target.Node,
		TargetCell:  job.Target.Cell,
	}
	result, err := n.offloadAuthority(ctx, request, job.Revision)
	if err != nil {
		return 0, err
	}
	if result.Stage == mesh.OffloadAborted {
		// Keep this entity next and rotate the failed attempt ID.
		return job.Cursor, nil
	}
	return id, nil
}
