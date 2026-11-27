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
	pending := make(map[foundation.EntityID]knownProjection)
	for _, record := range records {
		id := record.Authority.Entity
		previous, found := pending[id]
		if !found {
			previous, found = n.known[id]
		}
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
				if horizon == 0 && len(records) == 1 {
					n.known[id] = next
					return nil
				}
			} else {
				entityRecord, err := entity.Restore(record.State)
				if err != nil {
					return err
				}
				next.replica = &ghost.Replica{Owner: n.member.Cell, Epoch: record.Authority.Epoch, View: entityRecord.View()}
			}
		} else if previous.replica == nil && !found && horizon == 0 {
			continue
		}
		pending[id] = next
	}
	if horizon > n.scopeRevision {
		// The complete indexed keyset excludes any prior owners already
		// absent at this storage revision. Later arrivals and activations
		// may have published after the prefix read and must be retained.
		for id, projection := range pending {
			if retiredProjection(id, projection, indexed, horizon) {
				pending[id] = knownProjection{}
			}
		}
		for id, projection := range n.known {
			if _, updated := pending[id]; !updated && retiredProjection(id, projection, indexed, horizon) {
				pending[id] = knownProjection{}
			}
		}
	}

	var previous []ghost.Replica
	if published := n.projection.Load(); published != nil {
		previous = published.replicas
	}
	count := len(previous)
	var changes []mesh.ReplicaChange
	for id, next := range pending {
		old := n.known[id].replica
		if old == next.replica {
			continue
		}
		if old == nil {
			count++
		}
		if next.replica == nil {
			count--
		}
		changes = append(changes, mesh.ReplicaChange{ID: id, Replica: next.replica})
	}

	if len(changes) != 0 {
		slices.SortFunc(changes, func(a, b mesh.ReplicaChange) int { return cmp.Compare(a.ID, b.ID) })
		if err := n.feed.PublishChanges(changes); err != nil {
			return err
		}
	}
	for id, projection := range pending {
		if projection.revision == 0 {
			delete(n.known, id)
		} else {
			n.known[id] = projection
		}
	}
	n.scopeRevision = max(n.scopeRevision, horizon)
	if len(changes) != 0 {
		n.projection.Store(&publishedProjection{replicas: mergeProjection(previous, changes, count)})
	}
	return nil
}

func retiredProjection(id foundation.EntityID, projection knownProjection, indexed []foundation.EntityID, horizon int64) bool {
	if projection.revision > horizon {
		return false
	}
	_, present := slices.BinarySearch(indexed, id)
	return !present || projection.replica == nil
}

func mergeProjection(previous []ghost.Replica, changes []mesh.ReplicaChange, count int) []ghost.Replica {
	next := make([]ghost.Replica, 0, count)
	read := 0
	for _, change := range changes {
		start := read
		for read < len(previous) && previous[read].View.ID < change.ID {
			read++
		}
		next = append(next, previous[start:read]...)
		if read < len(previous) && previous[read].View.ID == change.ID {
			read++
		}
		if change.Replica != nil {
			next = append(next, *change.Replica)
		}
	}
	return append(next, previous[read:]...)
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
