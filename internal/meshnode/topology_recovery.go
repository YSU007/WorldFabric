package meshnode

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

const (
	topologyRecoveryInterval    = time.Second
	topologyRecoveryTimeout     = 5 * time.Second
	topologyRecoveryLogInterval = 30 * time.Second
)

// runTopologyRecovery resumes durable work independently of the admin
// request context. Multiple workers may drive the same plan under Store CAS.
func (n *Node) runTopologyRecovery(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	var lastWarning time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}

		attempt, cancel := context.WithTimeout(ctx, topologyRecoveryTimeout)
		topology, completed, err := n.store.ResumeTopology(attempt)
		cancel()
		if ctx.Err() != nil {
			return
		}
		if completed && err == nil && topology.ChangeID != "" {
			slog.Info("topology change recovered", "node", n.member.Node,
				"change_id", topology.ChangeID, "topology_version", topology.Version)
		} else if err != nil && !errors.Is(err, authority.ErrNotFound) &&
			!errors.Is(err, authority.ErrConflict) && !errors.Is(err, authority.ErrFrozen) &&
			!errors.Is(err, authority.ErrTopologyCanceled) &&
			time.Since(lastWarning) >= topologyRecoveryLogInterval {
			lastWarning = time.Now()
			slog.Warn("topology recovery deferred", "node", n.member.Node, "error", err)
		}
		timer.Reset(topologyRecoveryInterval)
	}
}

// RetargetTopology durably replaces a missing destination in an in-flight geometry change.
func (n *Node) RetargetTopology(ctx context.Context, request mesh.TopologyRetargetRequest) error {
	if n.store == nil {
		return ErrPersistentMode
	}
	old, _, err := n.topologyAssignment(ctx, request.FailedNode)
	if err != nil {
		return err
	}
	next, _, err := n.topologyAssignment(ctx, request.ReplacementNode)
	if err != nil {
		return err
	}
	if old.Cell != next.Cell {
		return ErrInactiveCell
	}
	return n.store.RetargetTopology(ctx, request.ID, request.FailedNode, request.ReplacementNode, next.Zone)
}
