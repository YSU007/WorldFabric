package meshnode

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

var (
	ErrInactiveCell     = errors.New("worker cell is not assigned in the active topology")
	ErrTopologyChanging = errors.New("topology changed during regional query")
	errMotionConfig     = errors.New("topology motion barriers differ from the worker configuration")
	errFrozenCell       = fmt.Errorf("%w: cell is unavailable during topology staging", ErrTopologyChanging)
)

type meshTopology struct {
	value     mesh.Topology
	revision  int64
	frozen    map[foundation.CellID]struct{}
	partition *partition.Fixed
	byCell    map[foundation.CellID]mesh.Assignment
	byNode    map[foundation.NodeID]mesh.Assignment
}

func newTopology(value mesh.Topology) (*meshTopology, error) {
	value.Assignments = slices.Clone(value.Assignments)
	value.MotionBarriers = slices.Clone(value.MotionBarriers)
	layout, err := value.Layout()
	if err != nil {
		return nil, err
	}
	top := &meshTopology{
		value: value, partition: layout, byCell: make(map[foundation.CellID]mesh.Assignment, len(value.Assignments)),
		byNode: make(map[foundation.NodeID]mesh.Assignment, len(value.Assignments)),
	}
	for _, assignment := range value.Assignments {
		top.byCell[assignment.Cell] = assignment
		top.byNode[assignment.Node] = assignment
	}
	return top, nil
}

func (n *Node) currentTopology(ctx context.Context) (*meshTopology, error) {
	if n.store == nil {
		return n.topology.Load(), nil
	}
	state, err := n.store.TopologyState(ctx)
	if err != nil {
		return nil, err
	}
	return n.adoptTopology(state)
}

func (n *Node) adoptTopology(state authority.TopologyState) (*meshTopology, error) {
	if n.config.DurableStickyOwnership != state.Topology.StickyOwnership {
		return nil, authority.ErrPlacementMode
	}
	if !slices.Equal(n.config.MotionBarriers, state.Topology.MotionBarriers) {
		return nil, errMotionConfig
	}
	cached := n.topology.Load()
	if cached != nil && cached.revision >= state.Revision {
		return cached, nil
	}
	next, err := newTopology(state.Topology)
	if err != nil {
		return nil, err
	}
	next.revision = state.Revision
	if len(state.FrozenCells) != 0 {
		next.frozen = make(map[foundation.CellID]struct{}, len(state.FrozenCells))
		for _, cell := range state.FrozenCells {
			next.frozen[cell] = struct{}{}
		}
	}
	for {
		latest := n.topology.Load()
		if latest != nil && latest.revision >= state.Revision {
			return latest, nil
		}
		if n.topology.CompareAndSwap(latest, next) {
			return next, nil
		}
	}
}

func (n *Node) Topology(ctx context.Context) (mesh.Topology, error) {
	current, err := n.currentTopology(ctx)
	if err != nil {
		return mesh.Topology{}, err
	}
	value := current.value
	value.Assignments = slices.Clone(value.Assignments)
	value.MotionBarriers = slices.Clone(value.MotionBarriers)
	return value, nil
}

func (n *Node) ApplyTopology(ctx context.Context, request mesh.TopologyPlan) (mesh.Topology, error) {
	if n.config.DurableStickyOwnership && !n.config.DurableStickyGeometry {
		return mesh.Topology{}, authority.ErrStickyFixedLayout
	}
	if err := n.checkTopologyAssignments(ctx, request); err != nil {
		return mesh.Topology{}, err
	}
	if n.config.DurableStickyGeometry {
		return n.store.ApplyStickyGeometry(ctx, request)
	}
	return n.store.ApplyTopology(ctx, request)
}

// SupportsTopologyPublication reports whether this Worker can publish reviewed
// geometry through one of the durable Runtime topology protocols.
func (n *Node) SupportsTopologyPublication() bool {
	return n.store != nil && (!n.config.DurableStickyOwnership || n.config.DurableStickyGeometry)
}

// SupportsStagedTopologyCancellation reports the mode covered by the scoped
// Management operation. Sticky balance has a different cancellation contract.
func (n *Node) SupportsStagedTopologyCancellation() bool {
	return n.store != nil && !n.config.DurableStickyOwnership
}

// CancelTopology uses the durable topology protocol to cancel a reservation.
func (n *Node) CancelTopology(ctx context.Context, changeID string) error {
	if n.store == nil {
		return ErrPersistentMode
	}
	return n.store.CancelTopology(ctx, changeID)
}

func (n *Node) TopologyProgress(ctx context.Context) (mesh.TopologyProgress, error) {
	if n.store == nil {
		return mesh.TopologyProgress{}, ErrPersistentMode
	}
	return n.store.TopologyProgress(ctx)
}

func (n *Node) checkTopologyAssignments(ctx context.Context, request mesh.TopologyPlan) error {
	if n.store == nil {
		return ErrPersistentMode
	}
	for _, assignment := range request.Assignments {
		node, exactZone, err := n.topologyAssignment(ctx, assignment.Node)
		if err != nil {
			return err
		}
		if node.Cell != assignment.Cell || (exactZone && node.Zone != assignment.Zone) {
			return ErrInactiveCell
		}
	}
	return nil
}

func (n *Node) topologyAssignment(ctx context.Context, id foundation.NodeID) (mesh.Assignment, bool, error) {
	if known, found := configuredAssignment(n.config, id); found {
		return known, false, nil
	}
	admission, err := n.store.NodeAdmission(ctx, id)
	if errors.Is(err, authority.ErrNotFound) {
		return mesh.Assignment{}, false, ErrInactiveCell
	}
	if err != nil {
		return mesh.Assignment{}, false, err
	}
	// Retain historical placement for validating a topology receipt replay.
	// A retired static ID may have used a different Zone in a past plan.
	// New layouts still require matching live members in the store CAS.
	return mesh.Assignment{Node: id, Cell: admission.Cell, Zone: admission.Zone}, !admission.Retired, nil
}

func (n *Node) activeAssignment(top *meshTopology) (mesh.Assignment, error) {
	assignment, ok := top.byNode[n.member.Node]
	if !ok || assignment.Cell != n.member.Cell {
		return mesh.Assignment{}, ErrInactiveCell
	}
	if _, frozen := top.frozen[assignment.Cell]; frozen {
		return mesh.Assignment{}, errFrozenCell
	}
	return assignment, nil
}

func configuredAssignment(config mesh.Config, node foundation.NodeID) (mesh.Assignment, bool) {
	for _, active := range config.Assignments {
		if active.Node == node {
			return active, true
		}
	}
	for _, standby := range config.Standby {
		if standby.Node == node {
			return mesh.Assignment{Node: node, Cell: standby.Cell, Bounds: config.Bounds, Zone: standby.Zone}, true
		}
	}
	return mesh.Assignment{}, false
}

func (n *Node) requireProjectionTopology(ctx context.Context, revision int64) error {
	live, err := n.currentTopology(ctx)
	if err != nil {
		return err
	}
	if live.revision != revision {
		return ErrTopologyChanging
	}
	_, err = n.activeAssignment(live)
	return err
}

func (n *Node) hydrateTopology(ctx context.Context, top *meshTopology) error {
	if n.store == nil {
		return nil
	}
	if _, err := n.activeAssignment(top); err != nil {
		if errors.Is(err, ErrInactiveCell) {
			// An idle standby can relay queries without consuming a local
			// work horizon.
			return nil
		}
		return err
	}
	n.topologyHydration.Lock()
	defer n.topologyHydration.Unlock()
	if n.projectedTopology.Load() >= top.revision {
		return nil
	}
	var work authority.WorkSnapshot
	var records []authority.Record
	var err error
	if n.workIndex != nil {
		work, err = n.workIndex.List(ctx, n.member.Node, false)
	} else {
		records, err = n.store.List(ctx)
	}
	if err != nil {
		return err
	}
	if err := n.requireProjectionTopology(ctx, top.revision); err != nil {
		return err
	}
	if n.workIndex != nil {
		err = n.installWork(work)
	} else {
		err = n.install(records...)
	}
	if err != nil {
		return err
	}
	n.markProjectedTopology(top.revision)
	return nil
}
