package authority

import (
	"context"
	"errors"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

var ErrPlacementSnapshot = errors.New("durable placement requires a coherent record and topology snapshot")

// SpatialPlacement records where a point was placed in the observed geometry.
// TopologyRevision also changes for owner-only publication or admission. The
// placement is read evidence and conveys no authority to write the entity.
type SpatialPlacement struct {
	Cell             foundation.CellID
	GeometryVersion  uint64
	TopologyRevision int64
}

// GetActivePlacement observes the authority record and its spatial placement
// from the same linearizable snapshot. Tombstones and legacy namespaces
// without a topology return an empty placement alongside the record.
func (s *Store) GetActivePlacement(ctx context.Context, id foundation.EntityID) (Record, SpatialPlacement, error) {
	return s.getActivePlacement(ctx, id, true)
}

func (s *Store) getActivePlacement(ctx context.Context, id foundation.EntityID, requireSnapshot bool) (Record, SpatialPlacement, error) {
	if id == 0 {
		return Record{}, SpatialPlacement{}, ErrNotFound
	}
	reads := exactRead{kv: s.kv}
	keys := []string{s.recordKey(id), s.topologyKey()}
	if err := reads.load(ctx, keys...); err != nil {
		return Record{}, SpatialPlacement{}, err
	}
	if requireSnapshot && len(reads.values) != len(keys) {
		return Record{}, SpatialPlacement{}, ErrPlacementSnapshot
	}
	record, err := s.recordAt(ctx, reads.get, id)
	if err != nil {
		return Record{}, SpatialPlacement{}, err
	}
	_, placement, err := s.readActiveRecordPlacement(ctx, reads.get, record)
	if err != nil {
		return Record{}, SpatialPlacement{}, err
	}
	return record, placement, nil
}

func (s *Store) readActiveRecordPlacement(ctx context.Context, get readKey, record Record) (topologySnapshot, SpatialPlacement, error) {
	// Command receipt replay can still refer to a tombstone after its
	// former Cell retires. It has no active spatial placement.
	if record.Deleted {
		return topologySnapshot{}, SpatialPlacement{}, nil
	}
	topology, err := s.readTopology(ctx, get)
	if err != nil {
		return topologySnapshot{}, SpatialPlacement{}, err
	}
	placement, err := topology.checkActivePlacement(record.Authority.Node, record.Authority.Cell, record.State.Position)
	if err != nil {
		return topologySnapshot{}, SpatialPlacement{}, err
	}
	return topology, placement, nil
}

func (live topologySnapshot) checkActivePlacement(node foundation.NodeID, cell foundation.CellID,
	position foundation.Vec2,
) (SpatialPlacement, error) {
	if !live.StickyOwnership {
		return live.checkCoupledPlacement(node, cell, position)
	}
	if live.frozen(cell) {
		return SpatialPlacement{}, ErrFrozen
	}
	if !live.allows(node, cell, position) {
		return SpatialPlacement{}, ErrFenced
	}
	if assignment, ok := live.spatialAssignmentAt(position); ok {
		return SpatialPlacement{
			Cell: assignment.Cell, GeometryVersion: live.EffectiveGeometryVersion(), TopologyRevision: live.revision,
		}, nil
	}
	return SpatialPlacement{}, ErrFenced
}

func (live topologySnapshot) spatialAssignmentAt(position foundation.Vec2) (mesh.Assignment, bool) {
	for _, assignment := range live.Assignments {
		if assignment.Bounds.Owns(position) {
			return assignment, true
		}
	}
	return mesh.Assignment{}, false
}

func (live topologySnapshot) checkCoupledPlacement(node foundation.NodeID, cell foundation.CellID,
	position foundation.Vec2,
) (SpatialPlacement, error) {
	if live.frozen(cell) {
		return SpatialPlacement{}, ErrFrozen
	}
	placement, matches := live.coupledPlacement(node, cell, position)
	if !matches {
		return SpatialPlacement{}, ErrFenced
	}
	return placement, nil
}

// coupledPlacement enforces co-location for creation and coupled writes. Resolve the
// assigned authority Cell separately from the geometric membership check.
// An absent layout retains the legacy authority-only behavior.
func (live topologySnapshot) coupledPlacement(node foundation.NodeID, cell foundation.CellID,
	position foundation.Vec2,
) (SpatialPlacement, bool) {
	if live.revision == 0 {
		return SpatialPlacement{}, true
	}
	assignment, found := live.authorityAssignment(node, cell)
	if !found || !assignment.Bounds.Owns(position) {
		return SpatialPlacement{}, false
	}
	return SpatialPlacement{
		Cell: assignment.Cell, GeometryVersion: live.EffectiveGeometryVersion(), TopologyRevision: live.revision,
	}, true
}
