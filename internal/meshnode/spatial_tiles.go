package meshnode

import (
	"context"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/meshreplica"
)

type SpatialTileInspection struct {
	meshreplica.TilePublication
	TopologyVersion uint64
}

func (n *Node) SpatialTileDepth() uint8 {
	if top := n.topology.Load(); top != nil && top.value.Bounds != n.config.Bounds {
		return 0
	}
	return n.config.SpatialTileDepth
}

// InspectSpatialTiles uses the same membership and topology fences as the
// detailed projection reader. Results are scoped to this Worker publication.
func (n *Node) InspectSpatialTiles(ctx context.Context, query spatial.TileRange) (SpatialTileInspection, error) {
	if n.config.SpatialTileDepth == 0 {
		return SpatialTileInspection{}, spatial.ErrTilesDisabled
	}
	if err := query.Validate(n.config.SpatialTileDepth); err != nil {
		return SpatialTileInspection{}, err
	}
	top, err := n.currentTopology(ctx)
	if err != nil {
		return SpatialTileInspection{}, err
	}
	if _, err := n.activeAssignment(top); err != nil {
		return SpatialTileInspection{}, err
	}
	if top.value.Bounds != n.config.Bounds {
		return SpatialTileInspection{}, ErrTopologyChanging
	}
	if n.store != nil {
		if !n.loaded.Load() || n.projectedTopology.Load() != top.revision {
			return SpatialTileInspection{}, errNotReady
		}
		if err := n.store.CheckMember(ctx, n.identity()); err != nil {
			return SpatialTileInspection{}, err
		}
	}
	page, err := n.feed.SpatialTiles(ctx, query)
	if err != nil {
		return SpatialTileInspection{}, err
	}
	if n.topology.Load() != top || n.store != nil && n.projectedTopology.Load() != top.revision {
		return SpatialTileInspection{}, ErrTopologyChanging
	}
	return SpatialTileInspection{TilePublication: page, TopologyVersion: top.value.Version}, ctx.Err()
}

// OpenCommittedTileObserver pins the same authority-store lineage that owns
// this Worker. Sampling never participates in Tick or the projection feed.
func (n *Node) OpenCommittedTileObserver(ctx context.Context) (*authority.CommittedTileObserver, error) {
	if n.store == nil || n.config.SpatialTileDepth == 0 {
		return nil, spatial.ErrTilesDisabled
	}
	_, cluster, sources, err := n.store.ReadSnapshotSuppliers(ctx, []foundation.NodeID{n.member.Node})
	if err != nil {
		return nil, err
	}
	if sources[0].Member != n.member {
		return nil, ErrStaleAuthority
	}
	return n.store.NewCommittedTileObserver(n.config.SpatialTileDepth, cluster, n.config.CommittedSpatialTileKinds, n.config.SimulationMode == simulation.EventDriven)
}
