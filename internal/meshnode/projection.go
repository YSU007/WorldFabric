package meshnode

import (
	"cmp"
	"slices"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

type knownProjection struct {
	revision int64
	replica  *ghost.Replica
}

type publishedProjection struct {
	replicas []ghost.Replica
}

// hasLocalReplica is a routing hint from the last published projection.
// The authoritative write path must still check ownership and membership.
func (n *Node) hasLocalReplica(id foundation.EntityID) bool {
	projected := n.projection.Load()
	if projected == nil {
		return false
	}
	_, found := slices.BinarySearchFunc(projected.replicas, id, func(replica ghost.Replica, target foundation.EntityID) int {
		return cmp.Compare(replica.View.ID, target)
	})
	return found
}

func (n *Node) markProjectedTopology(revision int64) {
	for previous := n.projectedTopology.Load(); revision > previous; previous = n.projectedTopology.Load() {
		if n.projectedTopology.CompareAndSwap(previous, revision) {
			return
		}
	}
}

func (n *Node) owns(record authority.Record) bool {
	a := record.Authority
	return a.Node == n.member.Node && a.Cell == n.member.Cell && a.Incarnation == n.member.Incarnation
}

func (n *Node) install(records ...authority.Record) error {
	return n.installAt(records, nil, 0)
}

func (n *Node) installWork(snapshot authority.WorkSnapshot) error {
	return n.installAt(snapshot.Records, snapshot.Indexed, snapshot.Revision)
}

func (n *Node) installAt(records []authority.Record, indexed []foundation.EntityID, horizon int64) error {
	n.projectionMu.Lock()
	defer n.projectionMu.Unlock()
	changed := false
	for _, record := range records {
		id := record.Authority.Entity
		previous, found := n.known[id]
		if record.Revision <= previous.revision || (!found && record.Revision <= n.scopeRevision) {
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
		} else if !found && horizon == 0 {
			continue
		}
		n.known[id] = next
	}
	if horizon > n.scopeRevision {
		// The complete indexed keyset excludes any prior owners already
		// absent at this storage revision. Later arrivals and activations
		// may have published after the prefix read and must be retained.
		for id, projection := range n.known {
			if projection.revision > horizon {
				continue
			}
			_, present := slices.BinarySearch(indexed, id)
			if !present || projection.replica == nil {
				delete(n.known, id)
				changed = changed || projection.replica != nil
			}
		}
		n.scopeRevision = horizon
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
	return n.localSelectedReplicas(mesh.ReplicaRequest{Bounds: bounds})
}

func (n *Node) localSelectedReplicas(selection mesh.ReplicaRequest) []ghost.Replica {
	published := n.projection.Load()
	if published == nil {
		return nil
	}
	var matches []ghost.Replica
	for _, replica := range published.replicas {
		if selection.Matches(replica.View.Position, replica.View.Kind) {
			matches = append(matches, replica.Clone())
		}
	}
	return matches
}
