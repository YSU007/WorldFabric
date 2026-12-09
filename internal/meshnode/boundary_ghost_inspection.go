package meshnode

import (
	"context"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/meshreplica"
)

type BoundaryReplica struct {
	Owner       foundation.CellID
	Supplier    foundation.NodeID
	Epoch       foundation.Epoch
	ViewVersion foundation.Version
}

type BoundaryInspection struct {
	ReplicaCell foundation.CellID
	SampledAt   time.Time
	Complete    bool
	Replicas    []BoundaryReplica
}

// InspectBoundaryGhosts reads only the bounded, committed boundary holds this
// Worker currently has. It neither opens a player cursor nor fetches a region.
func (n *Node) InspectBoundaryGhosts(ctx context.Context, id foundation.EntityID) (BoundaryInspection, error) {
	if err := ctx.Err(); err != nil {
		return BoundaryInspection{}, err
	}
	if n.boundaryGhosts == nil {
		return BoundaryInspection{}, ErrPersistentMode
	}
	retained := n.boundaryGhosts
	top := n.topology.Load()
	current := retained.current.Load()
	if retained.closed.Load() || top == nil || current == nil || current.revision != top.revision ||
		time.Since(current.sampledAt) >= 2*boundaryGhostRefresh {
		return BoundaryInspection{}, meshreplica.ErrObservationStale
	}
	out := BoundaryInspection{ReplicaCell: n.member.Cell, SampledAt: current.sampledAt,
		Complete: len(current.strips) == len(current.bands), Replicas: []BoundaryReplica{}}
	for _, hold := range current.strips {
		row, found, ready := retained.cache.FreshEntity(hold.observer, hold.source, hold.band.bounds, id)
		out.Complete = out.Complete && ready
		if found {
			out.Replicas = append(out.Replicas, BoundaryReplica{Owner: row.Owner, Supplier: hold.source.Peer.Node,
				Epoch: row.Epoch, ViewVersion: row.View.Version})
		}
	}
	if n.topology.Load() != top || retained.current.Load() != current || retained.closed.Load() {
		return BoundaryInspection{}, meshreplica.ErrObservationStale
	}
	return out, nil
}

type BoundaryGhostRegion struct {
	SourceCell foundation.CellID
	Supplier   foundation.NodeID
	Bounds     foundation.Bounds
	Count      *uint64
}

type BoundaryGhostRegions struct {
	ReplicaCell foundation.CellID
	SampledAt   time.Time
	Complete    bool
	Regions     []BoundaryGhostRegion
}

// InspectBoundaryGhostRegions samples the configured, admitted corridor set
// without opening leases or scanning members. Missing counts are preserved.
func (n *Node) InspectBoundaryGhostRegions(ctx context.Context) (BoundaryGhostRegions, error) {
	if err := ctx.Err(); err != nil {
		return BoundaryGhostRegions{}, err
	}
	if n.boundaryGhosts == nil {
		return BoundaryGhostRegions{}, ErrPersistentMode
	}
	retained := n.boundaryGhosts
	top := n.topology.Load()
	current := retained.current.Load()
	if retained.closed.Load() || top == nil || current == nil || current.revision != top.revision ||
		time.Since(current.sampledAt) >= 2*boundaryGhostRefresh {
		return BoundaryGhostRegions{}, meshreplica.ErrObservationStale
	}
	if _, err := n.activeAssignment(top); err != nil {
		return BoundaryGhostRegions{}, err
	}
	out := BoundaryGhostRegions{ReplicaCell: n.member.Cell, SampledAt: current.sampledAt, Complete: true,
		Regions: make([]BoundaryGhostRegion, 0, len(current.bands))}
	for _, band := range current.bands {
		result := BoundaryGhostRegion{SourceCell: band.cell, Supplier: band.node, Bounds: band.bounds}
		if hold, exists := current.strips[band.cell]; exists {
			rows, ready := retained.cache.FreshRectangleCount(hold.observer, hold.source, hold.band.bounds)
			if ready && rows == hold.rows {
				count := uint64(rows)
				result.Count = &count
			}
		}
		out.Complete = out.Complete && result.Count != nil
		out.Regions = append(out.Regions, result)
	}
	if n.topology.Load() != top || retained.current.Load() != current || retained.closed.Load() {
		return BoundaryGhostRegions{}, meshreplica.ErrObservationStale
	}
	return out, ctx.Err()
}
