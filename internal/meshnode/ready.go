package meshnode

import (
	"context"
	"errors"
)

var errNotReady = errors.New("world worker has not loaded authority")

// ready checks the live coordination path and the current worker incarnation.
func (n *Node) ready(ctx context.Context) error {
	if n.store != nil {
		if !n.loaded.Load() {
			return errNotReady
		}
		return n.store.CheckMember(ctx, n.identity())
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
