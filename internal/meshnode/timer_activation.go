package meshnode

import (
	"context"
	"errors"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

const activateTimerPath = "/internal/v3/activate-timer"

// callTimerActivation handles the notice unless the peer explicitly lacks
// this route. Other failures leave recovery to the durable target work index.
func (n *Node) callTimerActivation(ctx context.Context, endpoint string, notice mesh.MigrationNotice) (bool, error) {
	err := mesh.Call(ctx, n.http, endpoint, activateTimerPath, n.config.Secret, notice, nil)
	var status *mesh.HTTPError
	return !errors.As(err, &status) || !status.MissingRoute(), err
}

func (n *Node) acceptTimerActivation(ctx context.Context, req mesh.MigrationNotice) error {
	return n.installTimerHandoff(ctx, req, "timer_activation_notice")
}

func (n *Node) installTimerHandoff(ctx context.Context, req mesh.MigrationNotice, method string) error {
	if n.store == nil {
		return ErrPersistentMode
	}
	record, state, err := n.store.ConfirmTimerActivation(ctx, n.identity(),
		authority.HandoffRef{Entity: req.Entity, ID: req.MigrationID})
	if err != nil {
		return err
	}
	top, err := n.adoptTopology(state)
	if err != nil {
		return err
	}
	if top.revision != state.Revision {
		return ErrTopologyChanging
	}
	if _, err := n.activeAssignment(top); err != nil {
		return err
	}
	// Committed ownership is already durable. Revision-ordered installation
	// protects later projections; a periodic work snapshot recovers lost notices.
	return n.installHandoffProjection(ctx, method, record)
}
