package meshnode

import (
	"context"
	"errors"
	"fmt"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func (n *Node) SupportsNodeDrain() bool {
	return n.store != nil && !n.config.DurableStickyOwnership
}

// DrainNode retires the source Cell by authorizing the existing staged merge
// protocol. It leaves the source process registered and idle after publication.
func (n *Node) DrainNode(ctx context.Context, request mesh.NodeDrainRequest) (mesh.Topology, error) {
	if !n.SupportsNodeDrain() {
		return mesh.Topology{}, ErrPersistentMode
	}
	if !request.Valid() {
		return mesh.Topology{}, entity.ErrInvalid
	}
	change := request.ChangeID()
	receipt, found, err := n.store.InspectTopologyReceipt(ctx, change)
	if err != nil {
		return mesh.Topology{}, err
	}
	if found {
		return confirmedDrain(receipt, request)
	}

	top, err := n.currentTopology(ctx)
	if err != nil {
		return mesh.Topology{}, err
	}
	if top.value.Version != request.ExpectedVersion {
		// A different request may have confirmed this same plan between the
		// first receipt read and the current topology read.
		receipt, found, err = n.store.InspectTopologyReceipt(ctx, change)
		if err != nil {
			return mesh.Topology{}, err
		}
		if found {
			return confirmedDrain(receipt, request)
		}
		return mesh.Topology{}, authority.ErrConflict
	}
	source, sourceFound := top.byCell[request.SourceCell]
	target, targetFound := top.byCell[request.TargetCell]
	if !sourceFound || !targetFound || source.Node != request.SourceNode || target.Node != request.TargetNode {
		return mesh.Topology{}, authority.ErrConflict
	}
	layout, err := partition.Merge(top.partition, request.TargetCell, request.SourceCell)
	if err != nil {
		return mesh.Topology{}, errors.Join(entity.ErrInvalid, err)
	}
	plan := mesh.TopologyPlan{ID: change, ExpectedVersion: request.ExpectedVersion, Staged: true,
		Assignments: make([]mesh.Assignment, 0, len(layout))}
	for _, cell := range layout {
		assignment := top.byCell[cell.ID]
		assignment.Bounds = cell.Bounds
		plan.Assignments = append(plan.Assignments, assignment)
	}
	result, err := n.ApplyTopology(ctx, plan)
	if err != nil {
		return mesh.Topology{}, err
	}
	return confirmedDrain(result, request)
}

func confirmedDrain(result mesh.Topology, request mesh.NodeDrainRequest) (mesh.Topology, error) {
	if result.ChangeID != request.ChangeID() || result.Version != request.ExpectedVersion+1 {
		return mesh.Topology{}, authority.ErrConflict
	}
	var retained bool
	for _, row := range result.Assignments {
		if row.Node == request.SourceNode || row.Cell == request.SourceCell {
			return mesh.Topology{}, fmt.Errorf("%w: confirmed topology still assigns the source", authority.ErrConflict)
		}
		retained = retained || row.Node == request.TargetNode && row.Cell == request.TargetCell
	}
	if !retained {
		return mesh.Topology{}, fmt.Errorf("%w: confirmed topology does not assign the requested target", authority.ErrConflict)
	}
	return result, nil
}
