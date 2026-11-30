package meshnode

import (
	"cmp"
	"slices"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

const maxSparseProjectionRows = 1024

// installSparseProjection requires projectionMu. It returns control to the
// full publication when the change set does not fit the staging bound.
func (n *Node) installSparseProjection(snapshot authority.WorkSnapshot) (bool, error) {
	records, indexed, horizon := snapshot.Records, snapshot.Indexed, snapshot.Revision
	previous := n.projection.Load()
	if previous == nil || len(previous.replicas) == 0 {
		return false, nil
	}
	pending := make(map[foundation.EntityID]knownProjection)
	for i, record := range records {
		id := record.Authority.Entity
		prior, staged := pending[id]
		found := staged
		if !staged {
			prior, found = n.known[id]
		}
		if record.Revision <= prior.revision || (!found && record.Revision <= n.scopeRevision) {
			continue
		}
		local := n.owns(record) && !record.Deleted
		if !local && !found && horizon == 0 {
			continue
		}
		if !staged && len(pending) == maxSparseProjectionRows {
			return false, nil
		}
		next := knownProjection{revision: record.Revision}
		if local {
			if prior.replica != nil && prior.replica.Epoch == record.Authority.Epoch &&
				prior.replica.View.Version == record.State.ViewVersion {
				next.replica = prior.replica
				if len(records) == 1 && horizon == 0 {
					n.known[id] = next
					return true, nil
				}
			} else {
				view, err := snapshot.PublicViewAt(i)
				if err != nil {
					return true, err
				}
				next.replica = &ghost.Replica{Owner: n.member.Cell, Epoch: record.Authority.Epoch, View: view}
			}
		}
		pending[id] = next
	}
	if horizon > n.scopeRevision {
		for id, projection := range pending {
			if retiredProjection(id, projection, indexed, horizon) {
				pending[id] = knownProjection{}
			}
		}
		for id, projection := range n.known {
			if _, updated := pending[id]; updated || !retiredProjection(id, projection, indexed, horizon) {
				continue
			}
			if len(pending) == maxSparseProjectionRows {
				return false, nil
			}
			pending[id] = knownProjection{}
		}
	}

	count := len(previous.replicas)
	var changes []mesh.ReplicaChange
	for id, next := range pending {
		prior := n.known[id].replica
		if prior == next.replica {
			continue
		}
		if prior == nil {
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
			return true, err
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
		n.projection.Store(&publishedProjection{replicas: mergeProjection(previous.replicas, changes, count)})
	}
	return true, nil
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
