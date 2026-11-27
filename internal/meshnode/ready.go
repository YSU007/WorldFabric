package meshnode

import (
	"context"
	"errors"
)

var errNotReady = errors.New("world worker has not loaded authority")

// ready checks the live coordination path and the current worker incarnation.
func (n *Node) ready(ctx context.Context) error {
	if n.store != nil {
		standby := n.configuredStandby()
		if !standby && !n.loaded.Load() {
			return errNotReady
		}
		if err := n.store.CheckMember(ctx, n.identity()); err != nil {
			return err
		}
		top, err := n.currentTopology(ctx)
		if err != nil {
			return err
		}
		if !standby {
			if _, err := n.activeAssignment(top); err != nil {
				return err
			}
		}
		// Idle standby readiness covers registration. Once assigned,
		// load the available local layout before declaring data-plane ready.
		return n.hydrateTopology(ctx, top)
	}
	members, err := n.directory.Members(ctx)
	if err != nil {
		return err
	}
	for _, member := range members {
		if member == n.member {
			return nil
		}
	}
	return errNotReady
}
