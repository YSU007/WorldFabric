package meshnode

import (
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
)

const maxProjectionScopeExceptions = 2 * maxSparseProjectionRows

// A nonnil set certifies that every other known row was live, included in the
// last proved roster, and at or below scopeRevision. Writes outside a complete
// publication enroll affected IDs. Overflow revokes the certificate.
type projectionScopeExceptions map[foundation.EntityID]struct{}

func (e *projectionScopeExceptions) remember(id foundation.EntityID) {
	if *e == nil {
		return
	}
	if len(*e) == maxProjectionScopeExceptions {
		if _, present := (*e)[id]; !present {
			*e = nil
		}
		return
	}
	(*e)[id] = struct{}{}
}

func (n *Node) setKnownProjection(id foundation.EntityID, projection knownProjection) {
	n.known[id] = projection
	n.projectionExceptions.remember(id)
}

func (n *Node) invalidateStampedProjection() {
	if n.config.StickyMotionStampedColdReuse {
		n.projectionMu.Lock()
		n.invalidateStampedProjectionLocked()
		n.projectionMu.Unlock()
	}
}

func (n *Node) invalidateStampedProjectionLocked() {
	n.projectedCold = authority.StampedColdPublication{}
	n.projectionExceptions = nil
}

func (n *Node) removeKnownProjection(id foundation.EntityID) {
	delete(n.known, id)
	delete(n.projectionExceptions, id)
}

// stageScopeRetirements computes equivalent retirements and the next bounded
// set without mutating state before publication succeeds. A previous set is
// admissible only when the caller proved the exact same complete keyset.
func (n *Node) stageScopeRetirements(pending map[foundation.EntityID]knownProjection, indexed []foundation.EntityID,
	horizon int64, previous projectionScopeExceptions, track bool,
) (projectionScopeExceptions, bool) {
	// A proved scope only visits pending rows and its bounded exceptions.
	// Search those IDs directly instead of rebuilding a bitmap for all rows.
	inventory := projectionInventory{indexed: indexed}
	if previous == nil {
		inventory = n.projectionInventory(indexed)
	}
	var next projectionScopeExceptions
	if track {
		next = n.scopeExceptionScratch
		if next == nil {
			next = make(projectionScopeExceptions, len(pending))
		} else {
			clear(next)
		}
	}
	for id, projection := range pending {
		if retiredProjection(id, projection, inventory, horizon) {
			pending[id] = knownProjection{}
		} else if projection.revision > horizon {
			next.remember(id)
		}
	}
	stage := func(id foundation.EntityID, projection knownProjection) bool {
		if _, updated := pending[id]; updated {
			return true
		}
		if projection.revision > horizon {
			next.remember(id)
			return true
		}
		if !retiredProjection(id, projection, inventory, horizon) {
			return true
		}
		if len(pending) == maxSparseProjectionRows {
			return false
		}
		pending[id] = knownProjection{}
		return true
	}
	if previous != nil {
		for id := range previous {
			if projection, known := n.known[id]; known && !stage(id, projection) {
				return nil, false
			}
		}
	} else {
		for id, projection := range n.known {
			if !stage(id, projection) {
				return nil, false
			}
		}
	}
	return next, true
}
