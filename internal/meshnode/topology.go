package meshnode

import (
	"context"
	"errors"
	"slices"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

var (
	ErrInactiveCell     = errors.New("worker cell is not assigned in the active topology")
	ErrTopologyChanging = errors.New("topology changed during regional query")
)

type meshTopology struct {
	value     mesh.Topology
	partition *partition.Fixed
	byCell    map[foundation.CellID]mesh.Assignment
	byNode    map[foundation.NodeID]mesh.Assignment
}

func newTopology(value mesh.Topology) (*meshTopology, error) {
	value.Assignments = slices.Clone(value.Assignments)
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
	cached := n.topology.Load()
	if n.store == nil {
		return cached, nil
	}
	value, err := n.store.Topology(ctx)
	if err != nil {
		return nil, err
	}
	if cached != nil && cached.value.Version >= value.Version {
		return cached, nil
	}
	next, err := newTopology(value)
	if err != nil {
		return nil, err
	}
	for {
		latest := n.topology.Load()
		if latest != nil && latest.value.Version >= value.Version {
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
	return value, nil
}

func (n *Node) ApplyTopology(ctx context.Context, request mesh.TopologyPlan) (mesh.Topology, error) {
	if n.store == nil {
		return mesh.Topology{}, ErrPersistentMode
	}
	for _, assignment := range request.Assignments {
		node, found := configuredAssignment(n.config, assignment.Node)
		if !found || node.Cell != assignment.Cell {
			return mesh.Topology{}, ErrInactiveCell
		}
	}
	return n.store.ApplyTopology(ctx, request)
}

func (n *Node) activeAssignment(top *meshTopology) (mesh.Assignment, error) {
	assignment, ok := top.byNode[n.member.Node]
	if !ok || assignment.Cell != n.member.Cell {
		return mesh.Assignment{}, ErrInactiveCell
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

func (n *Node) requireProjectionTopology(ctx context.Context, version uint64) error {
	live, err := n.currentTopology(ctx)
	if err != nil {
		return err
	}
	if live.value.Version != version {
		return ErrTopologyChanging
	}
	_, err = n.activeAssignment(live)
	return err
}

func (n *Node) hydrateTopology(ctx context.Context, top *meshTopology) error {
	if n.store == nil || n.projectedTopology.Load() >= top.value.Version {
		return nil
	}
	if _, err := n.activeAssignment(top); err != nil {
		// An idle standby may route a regional query to active peers. It
		// must not consume its own work horizon before publication.
		return nil
	}
	n.topologyHydration.Lock()
	defer n.topologyHydration.Unlock()
	if n.projectedTopology.Load() >= top.value.Version {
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
	if err := n.requireProjectionTopology(ctx, top.value.Version); err != nil {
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
	n.projectedTopology.Store(top.value.Version)
	return nil
}
