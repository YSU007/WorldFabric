package meshnode

import (
	"cmp"
	"slices"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

const maxSparseProjectionRows = 2048

// projectionInventory represents the complete sorted work keyset for one
// publication. A bitmap avoids a binary search per known entity when the
// sampled IDs occupy a bounded interval, including interleaved placement.
type projectionInventory struct {
	indexed []foundation.EntityID
	first   foundation.EntityID
	bits    []uint64
}

func (n *Node) projectionInventory(indexed []foundation.EntityID) projectionInventory {
	const minimumRows, maximumSpan = 1024, 2 * 1024 * 1024
	if len(indexed) >= minimumRows {
		first := indexed[0]
		span := uint64(indexed[len(indexed)-1] - first)
		if span < maximumSpan && span/uint64(len(indexed)) < 16 {
			words := int(span/64 + 1)
			if words > cap(n.projectionBits) {
				n.projectionBits = make([]uint64, words)
			} else {
				n.projectionBits = n.projectionBits[:words]
				clear(n.projectionBits)
			}
			for _, id := range indexed {
				offset := id - first
				n.projectionBits[offset/64] |= uint64(1) << (offset % 64)
			}
			return projectionInventory{first: first, bits: n.projectionBits}
		}
	}
	return projectionInventory{indexed: indexed}
}

func (inventory projectionInventory) contains(id foundation.EntityID) bool {
	if inventory.bits == nil {
		_, present := slices.BinarySearch(inventory.indexed, id)
		return present
	}
	offset := id - inventory.first
	word := offset / 64
	return word < foundation.EntityID(len(inventory.bits)) && inventory.bits[word]&(uint64(1)<<(offset%64)) != 0
}

// installSparseProjection requires projectionMu. It returns control to the
// full publication when the change set does not fit the staging bound.
func (n *Node) installSparseProjection(snapshot authority.WorkSnapshot, rows tickPublicationRows, capture *projectionActivationCapture) (bool, error) {
	records, indexed, horizon := snapshot.Records, snapshot.Indexed, snapshot.Revision
	previous := n.projection.Load()
	if previous == nil || (len(previous.replicas) == 0 && len(previous.pages) == 0) {
		return false, nil
	}
	pending := make(map[foundation.EntityID]knownProjection)
	layout := snapshot.StampedColdLayout()
	publication := snapshot.StampedColdPublication()
	knownCold := horizon > n.scopeRevision && publication.Follows(n.projectedCold)
	if !knownCold {
		rows.classified = false
	}
	for start, end := rows.next(&snapshot, 0); start < end; start, end = rows.next(&snapshot, end) {
		for i := start; i < end; i++ {
			record := &records[i]
			if knownCold && !rows.classified && layout.SameStampedColdRow(i, record) {
				continue
			}
			id := record.Authority.Entity
			prior, staged := pending[id]
			found := staged
			if !staged {
				prior, found = n.known[id]
			}
			if record.Revision <= prior.revision || (!found && record.Revision <= n.scopeRevision) {
				continue
			}
			local := n.owns(*record) && !record.Deleted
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
						n.setKnownProjection(id, next)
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
			if capture != nil && record.Migration != nil {
				capture.observe(record, prior, next)
			}
			pending[id] = next
		}
	}
	advance := horizon > n.scopeRevision
	var nextExceptions, candidates projectionScopeExceptions
	if advance {
		track := n.config.StickyMotionStampedScopeReuse && !rows.uncertain && publication != (authority.StampedColdPublication{})
		if track && knownCold {
			candidates = n.projectionExceptions
		}
		var staged bool
		nextExceptions, staged = n.stageScopeRetirements(pending, indexed, horizon, candidates, track)
		if !staged {
			return false, nil
		}
	}

	var changes []mesh.ReplicaChange
	for id, next := range pending {
		prior := n.known[id].replica
		if prior == next.replica {
			continue
		}
		changes = append(changes, mesh.ReplicaChange{ID: id, Replica: next.replica})
	}
	if len(changes) != 0 {
		slices.SortFunc(changes, func(a, b mesh.ReplicaChange) int { return cmp.Compare(a.ID, b.ID) })
		if err := n.feed.ApplyChanges(changes); err != nil {
			return true, err
		}
	}
	var priorExceptions projectionScopeExceptions
	if advance {
		priorExceptions = n.projectionExceptions
		n.projectionExceptions = nil
	}
	for id, projection := range pending {
		if projection.revision == 0 {
			n.removeKnownProjection(id)
		} else {
			n.setKnownProjection(id, projection)
		}
	}
	if advance {
		n.projectionExceptions = nextExceptions
		n.scopeExceptionScratch = priorExceptions
		if candidates != nil {
			n.load.workTickSample.stampedScopeReconciliations.Add(1)
			n.load.workTickSample.stampedScopeExceptionRows.Add(uint64(len(candidates)))
			if publication != n.projectedCold {
				n.load.workTickSample.stampedScopeSuccessors.Add(1)
			}
		}
		if rows.classified && len(rows.dirty) != 0 {
			n.load.workTickSample.stampedScopeAcknowledgedRows.Add(uint64(len(rows.dirty)))
		}
	}
	n.scopeRevision = max(n.scopeRevision, horizon)
	if len(changes) != 0 {
		pages := previous.pages
		if pages == nil {
			// Keep ordered appends and full publications on the flat
			// representation until the first successful sparse change.
			pages = makeProjectionPages(previous.replicas)
		}
		pages, _, _ = patchProjectionPages(pages, changes)
		n.projection.Store(&publishedProjection{pages: pages})
	}
	return true, nil
}

func retiredProjection(id foundation.EntityID, projection knownProjection, inventory projectionInventory, horizon int64) bool {
	return projection.revision <= horizon && (projection.replica == nil || !inventory.contains(id))
}
