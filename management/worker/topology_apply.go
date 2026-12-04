package worker

import (
	"context"
	"errors"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/meshnode"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func (b *Backend) TopologyApplyEnabled() bool { return b.node.SupportsTopologyPublication() }

func (b *Backend) TopologyApply(ctx context.Context, scope v1.ControlScope,
	command v1.TopologyApplyRequest,
) (v1.TopologyApplyReceipt, error) {
	if !b.TopologyApplyEnabled() {
		return v1.TopologyApplyReceipt{}, v1.ErrUnsupported
	}
	if err := command.Validate(); err != nil {
		return v1.TopologyApplyReceipt{}, err
	}
	if scope.WorldID != b.id.World || scope.SpaceID != b.id.Space || scope.InstanceID != b.id.Incarnation {
		return v1.TopologyApplyReceipt{}, v1.ErrForbidden
	}
	plan := mesh.TopologyPlan{ID: command.Plan.ChangeID, ExpectedVersion: command.Plan.ExpectedVersion,
		Staged:      b.node.SupportsStagedTopologyCancellation(),
		Assignments: make([]mesh.Assignment, 0, len(command.Plan.Assignments))}
	for _, assignment := range command.Plan.Assignments {
		plan.Assignments = append(plan.Assignments, mesh.Assignment{
			Cell: assignment.Cell, Node: assignment.Worker, Bounds: assignment.Bounds, Zone: assignment.Zone,
		})
	}
	topology, err := b.node.ApplyTopology(ctx, plan)
	switch {
	case err == nil:
		return v1.TopologyApplyReceipt{ControlScope: scope, ChangeID: topology.ChangeID,
			ExpectedVersion: plan.ExpectedVersion, TopologyVersion: topology.Version, Outcome: "published"}, nil
	case errors.Is(err, authority.ErrConflict), errors.Is(err, authority.ErrNoMember), errors.Is(err, authority.ErrFenced),
		errors.Is(err, authority.ErrFrozen), errors.Is(err, authority.ErrStickyMergeNotDrained), errors.Is(err, meshnode.ErrInactiveCell):
		return v1.TopologyApplyReceipt{}, v1.ErrConflict
	case errors.Is(err, authority.ErrStickyFixedLayout):
		return v1.TopologyApplyReceipt{}, v1.ErrUnsupported
	default:
		return v1.TopologyApplyReceipt{}, inspectError(err)
	}
}
