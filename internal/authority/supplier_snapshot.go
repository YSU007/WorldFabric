package authority

import (
	"context"
	"errors"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

var ErrSupplierSnapshotUnsupported = errors.New("supplier snapshot requires an identified authority store")

// ReadSnapshotSuppliers reads the topology and exact member rows together.
// Callers can compare the returned key revisions without being affected by
// ordinary entity writes that advance the store's global revision.
func (s *Store) ReadSnapshotSuppliers(ctx context.Context, nodes []foundation.NodeID) (TopologyState, uint64, []mesh.SnapshotSupplier, error) {
	if len(nodes) == 0 || len(nodes) > mesh.MaxStickyAssignments+1 {
		return TopologyState{}, 0, nil, ErrConflict
	}
	kv := s.kv
	if s.motionPages != nil {
		// These keys use their original layout in compact namespaces.
		kv = s.motionPages.raw
	}
	identified, ok := kv.(authoritykv.IdentifiedStore)
	if !ok {
		return TopologyState{}, 0, nil, ErrSupplierSnapshotUnsupported
	}
	keys := make([]string, len(nodes)+1)
	keys[0] = s.topologyKey()
	for i, node := range nodes {
		if !validName(string(node)) {
			return TopologyState{}, 0, nil, ErrNoMember
		}
		keys[i+1] = s.memberKey(node)
	}
	read, err := identified.GetManyWithIdentity(ctx, keys)
	if err != nil {
		return TopologyState{}, 0, nil, err
	}
	if read.ClusterID == 0 || read.Revision <= 0 {
		return TopologyState{}, 0, nil, authoritykv.ErrUnavailable
	}
	if len(read.Values) != len(keys) {
		return TopologyState{}, 0, nil, ErrNoMember
	}
	for i, row := range read.Values {
		if row.Key != keys[i] || row.Revision <= 0 || row.Revision > read.Revision {
			return TopologyState{}, 0, nil, authoritykv.ErrUnavailable
		}
	}
	live, err := s.readTopology(ctx, func(context.Context, string) (authoritykv.Value, bool, error) {
		return read.Values[0], true, nil
	})
	if err != nil {
		return TopologyState{}, 0, nil, err
	}
	suppliers := make([]mesh.SnapshotSupplier, len(nodes))
	for i, id := range nodes {
		row := read.Values[i+1]
		member, err := decodeMember(row)
		if err != nil || member.Node != id {
			return TopologyState{}, 0, nil, ErrNoMember
		}
		suppliers[i] = mesh.SnapshotSupplier{Member: member, Revision: row.Revision}
	}
	return live.state(), read.ClusterID, suppliers, nil
}
