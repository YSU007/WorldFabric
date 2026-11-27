package meshnode

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/protocol/mesh"
)

func (n *Node) Query(ctx context.Context, bounds foundation.Bounds) ([]entity.View, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	region, err := interest.Rectangle(bounds)
	if err != nil {
		return nil, err
	}
	candidates := n.topology.Intersect(nil, bounds)
	var members map[foundation.NodeID]mesh.Member
	byID := make(map[foundation.EntityID]ghost.Replica)
	merge := func(replica ghost.Replica) {
		current, exists := byID[replica.View.ID]
		if !exists || replica.Epoch > current.Epoch ||
			(replica.Epoch == current.Epoch && replica.View.Version > current.View.Version) {
			byID[replica.View.ID] = replica
		}
	}
	for _, cell := range candidates {
		if cell == n.member.Cell {
			if n.store != nil {
				for _, replica := range n.localReplicas(bounds) {
					merge(replica)
				}
				continue
			}
			local, err := n.space.Query(region)
			if err != nil {
				return nil, err
			}
			for _, view := range local {
				merge(ghost.Replica{Owner: cell, Epoch: 1, View: view})
			}
			continue
		}
		if members == nil {
			members, err = n.peers(ctx)
			if err != nil {
				return nil, err
			}
		}
		peer, ok := members[n.byCell[cell]]
		if !ok || peer.Cell != cell {
			return nil, fmt.Errorf("%w: cell %s", ErrPeerUnavailable, cell)
		}
		replicas, err := n.cache.Pull(ctx, string(peer.Node)+"\x00"+string(peer.Cell)+"\x00"+peer.Incarnation, bounds,
			func(ctx context.Context, request mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
				var frame mesh.ReplicaFrame
				if err := mesh.Call(ctx, n.http, peer.Endpoint, "/internal/v1/replica", n.config.Secret, request, &frame); err != nil {
					return mesh.ReplicaFrame{}, err
				}
				if frame.Generation != peer.Incarnation {
					return mesh.ReplicaFrame{}, ErrStaleAuthority
				}
				for _, change := range frame.Changes {
					if change.Replica != nil && change.Replica.Owner != peer.Cell {
						return mesh.ReplicaFrame{}, ErrStaleAuthority
					}
				}
				return frame, nil
			})
		if err != nil {
			return nil, fmt.Errorf("%w: cell %s: %w", ErrPeerUnavailable, cell, err)
		}
		for _, replica := range replicas {
			merge(replica)
		}
	}
	results := make([]entity.View, 0, len(byID))
	for _, replica := range byID {
		results = append(results, replica.View)
	}
	slices.SortFunc(results, func(a, b entity.View) int { return cmp.Compare(a.ID, b.ID) })
	return results, nil
}

func (n *Node) peers(ctx context.Context) (map[foundation.NodeID]mesh.Member, error) {
	n.membersMu.Lock()
	defer n.membersMu.Unlock()
	if n.members != nil && time.Since(n.readAt) < n.config.CacheMaxAge {
		return n.members, nil
	}
	var members []mesh.Member
	var err error
	if n.store != nil {
		members, err = n.store.Members(ctx)
	} else {
		members, err = n.directory.Members(ctx)
	}
	if err != nil {
		return nil, fmt.Errorf("%w: directory: %w", ErrPeerUnavailable, err)
	}
	next := make(map[foundation.NodeID]mesh.Member, len(members))
	for _, member := range members {
		next[member.Node] = member
	}
	n.members, n.readAt = next, time.Now()
	return next, nil
}
