package meshnode

import (
	"cmp"
	"slices"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/internal/authority"
)

type knownProjection struct {
	revision int64
	replica  *ghost.Replica
}

type publishedProjection struct {
	replicas []ghost.Replica
}

func (n *Node) owns(record authority.Record) bool {
	a := record.Authority
	return a.Node == n.member.Node && a.Cell == n.member.Cell && a.Incarnation == n.member.Incarnation
}

func (n *Node) install(records ...authority.Record) error {
	n.projectionMu.Lock()
	defer n.projectionMu.Unlock()
	changed := false
	for _, record := range records {
		id := record.Authority.Entity
		previous, found := n.known[id]
		if record.Revision <= previous.revision {
			continue
		}
		next := knownProjection{revision: record.Revision}
		if n.owns(record) && !record.Deleted {
			// Authority reads already validated the snapshot. A matching
			// epoch and public version need no component copies.
			if previous.replica != nil && previous.replica.Epoch == record.Authority.Epoch &&
				previous.replica.View.Version == record.State.ViewVersion {
				next.replica = previous.replica
			} else {
				entityRecord, err := entity.Restore(record.State)
				if err != nil {
					return err
				}
				next.replica = &ghost.Replica{Owner: n.member.Cell, Epoch: record.Authority.Epoch, View: entityRecord.View()}
				changed = true
			}
		} else if previous.replica != nil {
			changed = true
		} else if !found {
			continue
		}
		n.known[id] = next
	}
	if !changed {
		return nil
	}
	next := &publishedProjection{replicas: make([]ghost.Replica, 0, len(n.known))}
	for _, known := range n.known {
		if known.replica != nil {
			next.replicas = append(next.replicas, *known.replica)
		}
	}
	slices.SortFunc(next.replicas, func(a, b ghost.Replica) int { return cmp.Compare(a.View.ID, b.View.ID) })
	if err := n.feed.Publish(next.replicas); err != nil {
		return err
	}
	n.projection.Store(next)
	return nil
}

func (n *Node) localReplicas(bounds foundation.Bounds) []ghost.Replica {
	published := n.projection.Load()
	if published == nil {
		return nil
	}
	var matches []ghost.Replica
	for _, replica := range published.replicas {
		if bounds.Contains(replica.View.Position) {
			matches = append(matches, replica.Clone())
		}
	}
	return matches
}
