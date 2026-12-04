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
	// Only the published slice lengths are visible. Appends may reuse
	// spare capacity. Replacing or removing rows allocates fresh storage.
	replicas []ghost.Replica
	pages    []projectionPage
}

type projectionPage struct {
	number   uint64
	replicas []ghost.Replica
}

// A paged publication copies only the occupied ID ranges being changed.
const projectionIDsPerPage = 256

func projectionPageNumber(id foundation.EntityID) uint64 {
	return uint64(id) / projectionIDsPerPage
}

func findProjectionPage(pages []projectionPage, number uint64) (int, bool) {
	return slices.BinarySearchFunc(pages, number, func(page projectionPage, target uint64) int {
		return cmp.Compare(page.number, target)
	})
}

// hasLocalReplica is a routing hint from the last published projection.
// The authoritative write path must still check ownership and membership.
func (n *Node) hasLocalReplica(id foundation.EntityID) bool {
	projected := n.projection.Load()
	if projected == nil {
		return false
	}
	replicas := projected.replicas
	if projected.pages != nil {
		position, found := findProjectionPage(projected.pages, projectionPageNumber(id))
		if !found {
			return false
		}
		replicas = projected.pages[position].replicas
	}
	_, found := slices.BinarySearchFunc(replicas, id, func(replica ghost.Replica, target foundation.EntityID) int {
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
	return n.installAt(authority.WorkSnapshot{Records: records}, tickPublicationRows{})
}

func (n *Node) installWork(snapshot authority.WorkSnapshot) error {
	return n.installAt(snapshot, tickPublicationRows{})
}

// Only the durable Tick supplies its classification and acknowledged dirty slots.
func (n *Node) installAt(snapshot authority.WorkSnapshot, rows tickPublicationRows) error {
	if snapshot.Revision == 0 {
		return n.installObserved(snapshot, rows, nil, nil)
	}
	journal := n.lifecycleJournal()
	if journal == nil {
		return n.installObserved(snapshot, rows, nil, nil)
	}
	var capture projectionActivationCapture
	if err := n.installObserved(snapshot, rows, nil, &capture); err != nil {
		return err
	}
	capture.publish(journal)
	return nil
}

func (n *Node) installObserved(snapshot authority.WorkSnapshot, rows tickPublicationRows, published func(),
	capture *projectionActivationCapture,
) (err error) {
	records, indexed, horizon := snapshot.Records, snapshot.Indexed, snapshot.Revision
	n.projectionMu.Lock()
	defer n.projectionMu.Unlock()
	if capture != nil {
		defer func() {
			if err == nil {
				capture.confirm(n.known)
			}
		}()
	}
	if published != nil {
		defer func() {
			if err == nil {
				published()
			}
		}()
	}
	if rows.uncertain {
		n.invalidateStampedProjectionLocked()
	}
	if !rows.uncertain && n.config.StickyMotionStampedColdReuse {
		previousHorizon := n.scopeRevision
		defer func() {
			// Failed or superseded publications cannot certify that all
			// unchanged cold rows reached the projected view.
			if err != nil || (horizon > 0 && (horizon <= previousHorizon || n.scopeRevision != horizon)) {
				n.invalidateStampedProjectionLocked()
			} else if horizon > 0 {
				n.projectedCold = snapshot.StampedColdPublication()
			}
		}()
	}
	if len(records) == 1 && indexed == nil && horizon == 0 {
		if handled, err := n.appendFreshProjection(records[0]); handled {
			return err
		}
	}
	if n.config.EventDeadlinePagedProjection && indexed == nil && horizon == 0 {
		return n.installProjectionPatch(records)
	}
	if n.config.DurableSparseProjection {
		if handled, err := n.installSparseProjection(snapshot, rows, capture); handled {
			return err
		}
		if capture != nil {
			capture.reset()
		}
	}
	return n.installFullProjection(snapshot, capture)
}

type projectionUndo struct {
	id       foundation.EntityID
	previous knownProjection
	found    bool
}

// installFullProjection requires projectionMu. The replica feed validates the
// entire replacement before publishing it. Until then, only the locked map
// may change, with one rollback entry per mutation.
func (n *Node) installFullProjection(snapshot authority.WorkSnapshot, capture *projectionActivationCapture) (err error) {
	records, indexed, horizon := snapshot.Records, snapshot.Indexed, snapshot.Revision
	undo := n.projectionUndo[:0]
	defer func() {
		if err != nil {
			for i := len(undo) - 1; i >= 0; i-- {
				entry := undo[i]
				if entry.found {
					n.known[entry.id] = entry.previous
				} else {
					delete(n.known, entry.id)
				}
			}
		} else if horizon > 0 {
			// Full rebuilds reconcile all membership. A later sparse
			// publication can establish an exception certificate again.
			n.scopeRevision = max(n.scopeRevision, horizon)
			n.projectionExceptions = nil
		} else if n.projectionExceptions != nil {
			for _, entry := range undo {
				n.projectionExceptions.remember(entry.id)
			}
		}
		if cap(undo) > maxSparseProjectionRows {
			n.projectionUndo = nil
		} else {
			clear(undo)
			n.projectionUndo = undo[:0]
		}
	}()
	changed := false
	for i, record := range records {
		id := record.Authority.Entity
		previous, found := n.known[id]
		next, accepted, err := n.nextKnownProjection(snapshot, i, previous, found)
		if err != nil {
			return err
		}
		if accepted {
			undo = append(undo, projectionUndo{id: id, previous: previous, found: found})
			n.known[id] = next
			if capture != nil && record.Migration != nil {
				capture.observe(&record, previous, next)
			}
			changed = changed || next.replica != previous.replica
		}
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
				undo = append(undo, projectionUndo{id: id, previous: projection, found: true})
				delete(n.known, id)
				changed = changed || projection.replica != nil
			}
		}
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
	if previous := n.projection.Load(); previous != nil && previous.pages != nil {
		next.pages = makeProjectionPages(next.replicas)
		next.replicas = nil
	}
	n.projection.Store(next)
	return nil
}

func (n *Node) nextKnownProjection(snapshot authority.WorkSnapshot, i int, previous knownProjection, found bool) (knownProjection, bool, error) {
	record, horizon := snapshot.Records[i], snapshot.Revision
	if record.Revision <= previous.revision || (!found && record.Revision <= n.scopeRevision) {
		return knownProjection{}, false, nil
	}
	next := knownProjection{revision: record.Revision}
	if !n.owns(record) || record.Deleted {
		return next, found || horizon != 0, nil
	}
	// Authority reads already validated the snapshot. A matching epoch
	// and public version need no component copies.
	if previous.replica != nil && previous.replica.Epoch == record.Authority.Epoch &&
		previous.replica.View.Version == record.State.ViewVersion {
		next.replica = previous.replica
		return next, true, nil
	}
	view, err := snapshot.PublicViewAt(i)
	if err != nil {
		return knownProjection{}, false, err
	}
	next.replica = &ghost.Replica{Owner: n.member.Cell, Epoch: record.Authority.Epoch, View: view}
	return next, true, nil
}

// installProjectionPatch requires projectionMu. Sparse records have no
// complete inventory horizon. Stage their net effects before changing either
// the public feed or the local projection, preserving per-record revision order.
func (n *Node) installProjectionPatch(records []authority.Record) error {
	if len(records) == 0 {
		return nil
	}
	pending := make(map[foundation.EntityID]knownProjection, len(records))
	snapshot := authority.WorkSnapshot{Records: records}
	for i, record := range records {
		id := record.Authority.Entity
		previous, found := pending[id]
		if !found {
			previous, found = n.known[id]
		}
		next, accepted, err := n.nextKnownProjection(snapshot, i, previous, found)
		if err != nil {
			return err
		}
		if accepted {
			pending[id] = next
		}
	}
	var patch []mesh.ReplicaChange
	for id, next := range pending {
		if next.replica != n.known[id].replica {
			patch = append(patch, mesh.ReplicaChange{ID: id, Replica: next.replica})
		}
	}
	var next *publishedProjection
	if len(patch) != 0 {
		slices.SortFunc(patch, func(a, b mesh.ReplicaChange) int { return cmp.Compare(a.ID, b.ID) })
		var previous []projectionPage
		if snapshot := n.projection.Load(); snapshot != nil {
			previous = snapshot.pages
			if previous == nil {
				previous = makeProjectionPages(snapshot.replicas)
			}
		}
		pages, rebuiltPages, copiedRows := patchProjectionPages(previous, patch)
		next = &publishedProjection{pages: pages}
		if err := n.feed.ApplyChanges(patch); err != nil {
			return err
		}
		n.load.eventProjection.observe(len(patch), rebuiltPages, copiedRows)
	}
	for id, projection := range pending {
		n.setKnownProjection(id, projection)
	}
	if next != nil {
		n.projection.Store(next)
	}
	return nil
}

func makeProjectionPages(replicas []ghost.Replica) []projectionPage {
	pages := make([]projectionPage, 0, (len(replicas)+projectionIDsPerPage-1)/projectionIDsPerPage)
	for len(replicas) != 0 {
		number := projectionPageNumber(replicas[0].View.ID)
		end := 1
		for end < len(replicas) && projectionPageNumber(replicas[end].View.ID) == number {
			end++
		}
		pages = append(pages, projectionPage{number: number, replicas: slices.Clone(replicas[:end])})
		replicas = replicas[end:]
	}
	return pages
}

func patchProjectionPages(previous []projectionPage, patch []mesh.ReplicaChange) ([]projectionPage, int, int) {
	next := make([]projectionPage, 0, len(previous))
	var rebuiltPages, copiedRows int
	for len(patch) != 0 {
		number := projectionPageNumber(patch[0].ID)
		end := 1
		for end < len(patch) && projectionPageNumber(patch[end].ID) == number {
			end++
		}
		at, found := findProjectionPage(previous, number)
		next = append(next, previous[:at]...)
		var rows []ghost.Replica
		if found {
			rows = previous[at].replicas
			at++
		}
		merged := patchProjectionPage(rows, patch[:end])
		rebuiltPages++
		copiedRows += len(merged)
		if len(merged) != 0 {
			next = append(next, projectionPage{number: number, replicas: merged})
		}
		previous, patch = previous[at:], patch[end:]
	}
	return append(next, previous...), rebuiltPages, copiedRows
}

func patchProjectionPage(previous []ghost.Replica, patch []mesh.ReplicaChange) []ghost.Replica {
	next := make([]ghost.Replica, 0, min(projectionIDsPerPage, len(previous)+len(patch)))
	for _, change := range patch {
		at, found := slices.BinarySearchFunc(previous, change.ID, func(replica ghost.Replica, id foundation.EntityID) int {
			return cmp.Compare(replica.View.ID, id)
		})
		next = append(next, previous[:at]...)
		if change.Replica != nil {
			next = append(next, *change.Replica)
		}
		if found {
			at++
		}
		previous = previous[at:]
	}
	return append(next, previous...)
}

// appendFreshProjection requires projectionMu. A fresh ID above the visible
// tail has no prior row to omit or replace.
func (n *Node) appendFreshProjection(record authority.Record) (bool, error) {
	id := record.Authority.Entity
	if _, known := n.known[id]; known || record.Revision <= n.scopeRevision || record.Deleted || !n.owns(record) {
		return false, nil
	}
	current := n.projection.Load()
	var tail []ghost.Replica
	if current != nil {
		tail = current.replicas
		if len(current.pages) > 0 {
			tail = current.pages[len(current.pages)-1].replicas
		}
	}
	if len(tail) > 0 && id <= tail[len(tail)-1].View.ID {
		return false, nil
	}
	view, err := record.State.PublicView()
	if err != nil {
		return true, err
	}
	if view.ID != id {
		return true, entity.ErrInvalid
	}
	replica := ghost.Replica{Owner: n.member.Cell, Epoch: record.Authority.Epoch, View: view}
	if err := n.feed.Add(replica); err != nil {
		return true, err
	}
	n.setKnownProjection(id, knownProjection{revision: record.Revision, replica: &replica})
	if current == nil || current.pages == nil {
		n.projection.Store(&publishedProjection{replicas: append(tail, replica)})
		return true, nil
	}
	pages := slices.Clone(current.pages)
	number := projectionPageNumber(id)
	if last := len(pages) - 1; last >= 0 && pages[last].number == number {
		pages[last].replicas = append(pages[last].replicas, replica)
	} else {
		pages = append(pages, projectionPage{number: number, replicas: []ghost.Replica{replica}})
	}
	n.projection.Store(&publishedProjection{pages: pages})
	return true, nil
}

func (n *Node) localReplicas(bounds foundation.Bounds) []ghost.Replica {
	return n.localSelectedReplicas(mesh.ReplicaRequest{Bounds: bounds})
}

func (n *Node) localSelectedReplicas(selection mesh.ReplicaRequest) []ghost.Replica {
	published := n.projection.Load()
	if published == nil {
		return nil
	}
	if published.pages == nil {
		return appendMatchingReplicas(nil, published.replicas, selection)
	}
	var matches []ghost.Replica
	for _, page := range published.pages {
		matches = appendMatchingReplicas(matches, page.replicas, selection)
	}
	return matches
}

func appendMatchingReplicas(matches, rows []ghost.Replica, selection mesh.ReplicaRequest) []ghost.Replica {
	for _, replica := range rows {
		if selection.Matches(replica.View.Position, replica.View.Kind) {
			matches = append(matches, replica.Clone())
		}
	}
	return matches
}
