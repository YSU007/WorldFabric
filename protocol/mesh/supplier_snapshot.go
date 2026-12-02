package mesh

import "distributed_world_engine/engine/foundation"

const SupplierSnapshotPath = "/internal/v3/query/suppliers"

// SupplierSnapshot describes a full-world sticky snapshot's authority suppliers
// from one identified, linearizable read. It contains no entity state.
type SupplierSnapshot struct {
	ClusterID        uint64             `json:"cluster_id,string"`
	TopologyVersion  uint64             `json:"topology_version"`
	TopologyRevision int64              `json:"topology_revision"`
	Suppliers        []SnapshotSupplier `json:"suppliers"`
}

type SnapshotSupplier struct {
	Member
	Revision int64 `json:"revision"`
}

type SupplierSnapshotRequest struct {
	World  foundation.WorldID `json:"world"`
	Space  foundation.SpaceID `json:"space"`
	Bounds foundation.Bounds  `json:"bounds"`
}

// SupplierSnapshotFence proves which authority may supply a full-world frame.
type SupplierSnapshotFence struct {
	World            foundation.WorldID `json:"world"`
	Space            foundation.SpaceID `json:"space"`
	ClusterID        uint64             `json:"cluster_id,string"`
	TopologyRevision int64              `json:"topology_revision"`
	MemberRevision   int64              `json:"member_revision"`
}

func (f SupplierSnapshotFence) Valid() bool {
	return f.World != "" && f.Space != "" && f.ClusterID != 0 && f.TopologyRevision > 0 && f.MemberRevision > 0
}
