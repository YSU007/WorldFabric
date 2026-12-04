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
		Complete: len(current.strips) == current.expected, Replicas: []BoundaryReplica{}}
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
