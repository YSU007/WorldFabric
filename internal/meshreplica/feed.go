// Package meshreplica implements bounded regional replication feeds and shared client caches.
package meshreplica

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/protocol/mesh"
)

var (
	ErrInvalidRequest = errors.New("invalid replica request")
	ErrInvalidFeed    = errors.New("invalid replica publication")
	ErrInvalidFrame   = errors.New("invalid replica frame")
	ErrCacheCapacity  = errors.New("replica cache capacity exhausted")
)

// Feed records ordered changes in the public projections of one authoritative
// cell. Publish accepts complete cell snapshots in their simulation order.
type Feed struct {
	mu         sync.RWMutex
	generation string
	sequence   uint64
	views      replicaSet
	candidates *candidateIndex
	tiles      *spatial.TileIndex
	tileDepth  uint8
	history    []publication
	start      int
	count      int
}

type publication struct {
	sequence uint64
	changes  []revision
}

type revision struct {
	id         foundation.EntityID
	before     foundation.Vec2
	beforeKind string
	hadBefore  bool
	after      ghost.Replica
	hasAfter   bool
}

// NewFeed retains at most historyLimit changing publications. A zero history
// limit serves full snapshots to lagging readers. Generation must identify the
// publisher incarnation and differ whenever its sequence is restarted.
func NewFeed(generation string, historyLimit int) *Feed {
	return &Feed{
		generation: generation, views: make(replicaSet),
		history: make([]publication, max(0, historyLimit)),
	}
}

// Publish replaces the cell view and advances the sequence if it changed.
// A rejected publication leaves both the current views and the log intact.
func (f *Feed) Publish(views []ghost.Replica) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.generation == "" {
		return ErrInvalidFeed
	}
	next := make(replicaSet, len(views))
	var changes []revision
	for _, view := range views {
		id := view.View.ID
		if !view.Valid() {
			return fmt.Errorf("%w: invalid entity %d", ErrInvalidFeed, id)
		}
		if _, exists := next[id]; exists {
			return fmt.Errorf("%w: duplicate entity %d", ErrInvalidFeed, id)
		}
		previous, exists := f.views[id]
		if exists {
			advance, err := advances(previous, view)
			if err != nil {
				return fmt.Errorf("%w: entity %d: %w", ErrInvalidFeed, id, err)
			}
			if !advance {
				next[id] = previous
				continue
			}
		}
		view = view.Clone()
		next[id] = view
		changes = append(changes, revision{
			id: id, before: previous.View.Position, beforeKind: previous.View.Kind, hadBefore: exists,
			after: view, hasAfter: true,
		})
	}
	for id, previous := range f.views {
		if _, exists := next[id]; !exists {
			changes = append(changes, revision{id: id, before: previous.View.Position, beforeKind: previous.View.Kind, hadBefore: true})
		}
	}
	if len(changes) == 0 {
		return nil
	}
	if f.sequence == math.MaxUint64 {
		return fmt.Errorf("%w: sequence exhausted", ErrInvalidFeed)
	}
	f.sequence++
	f.views = next
	f.updateCandidates(changes...)
	if f.tiles != nil {
		f.updateTiles(changes)
	}
	f.remember(publication{sequence: f.sequence, changes: changes})
	return nil
}

// ApplyChanges publishes a sparse set of replacements and removals. IDs
// must be strictly increasing. Unlisted views keep their previous values.
// All changes share one sequence, and a rejected patch leaves no effects.
func (f *Feed) ApplyChanges(patch []mesh.ReplicaChange) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.generation == "" {
		return ErrInvalidFeed
	}
	changes := make([]revision, 0, len(patch))
	var last foundation.EntityID
	for _, item := range patch {
		id := item.ID
		if id <= last {
			return fmt.Errorf("%w: unordered or duplicate entity %d", ErrInvalidFeed, id)
		}
		last = id
		previous, exists := f.views[id]
		change := revision{id: id, before: previous.View.Position, beforeKind: previous.View.Kind, hadBefore: exists}
		if item.Replica == nil {
			if exists {
				changes = append(changes, change)
			}
			continue
		}
		incoming := *item.Replica
		if incoming.View.ID != id || !incoming.Valid() {
			return fmt.Errorf("%w: invalid entity %d", ErrInvalidFeed, id)
		}
		if exists {
			advance, err := advances(previous, incoming)
			if err != nil {
				return fmt.Errorf("%w: entity %d: %w", ErrInvalidFeed, id, err)
			}
			if !advance {
				continue
			}
		}
		change.after, change.hasAfter = incoming.Clone(), true
		changes = append(changes, change)
	}
	if len(changes) == 0 {
		return nil
	}
	if f.sequence == math.MaxUint64 {
		return fmt.Errorf("%w: sequence exhausted", ErrInvalidFeed)
	}
	for _, change := range changes {
		if change.hasAfter {
			f.views[change.id] = change.after
		} else {
			delete(f.views, change.id)
		}
	}
	f.sequence++
	f.updateCandidates(changes...)
	if f.tiles != nil {
		f.updateTiles(changes)
	}
	f.remember(publication{sequence: f.sequence, changes: changes})
	return nil
}

// Add publishes one previously absent replica without changing the rest of the
// feed. It owns the added view and retains one changing publication.
func (f *Feed) Add(view ghost.Replica) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.generation == "" {
		return ErrInvalidFeed
	}
	id := view.View.ID
	if !view.Valid() {
		return fmt.Errorf("%w: invalid entity %d", ErrInvalidFeed, id)
	}
	if _, exists := f.views[id]; exists {
		return fmt.Errorf("%w: duplicate entity %d", ErrInvalidFeed, id)
	}
	if f.sequence == math.MaxUint64 {
		return fmt.Errorf("%w: sequence exhausted", ErrInvalidFeed)
	}
	view = view.Clone()
	f.views[id] = view
	f.sequence++
	change := revision{id: id, after: view, hasAfter: true}
	f.updateCandidates(change)
	if f.tiles != nil {
		f.updateTiles([]revision{change})
	}
	f.remember(publication{sequence: f.sequence, changes: []revision{change}})
	return nil
}

func (f *Feed) Frame(req mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
	frame, _, err := f.FrameWithSelection(req)
	return frame, err
}

// FrameWithSelection also reports whether a reset used the spatial index.
// The selection is sampled with the frame's own publication and generation.
func (f *Feed) FrameWithSelection(req mesh.ReplicaRequest) (mesh.ReplicaFrame, bool, error) {
	if !req.ValidSelection() {
		return mesh.ReplicaFrame{}, false, ErrInvalidRequest
	}

	f.mu.RLock()
	defer f.mu.RUnlock()

	if f.generation == "" {
		return mesh.ReplicaFrame{}, false, ErrInvalidFeed
	}
	frame := mesh.ReplicaFrame{Generation: f.generation, Sequence: f.sequence}
	var indexed bool
	if req.Generation != f.generation || req.After > f.sequence || req.After < f.sequence-uint64(f.count) {
		frame.Reset = true
		appendReplica := func(replica ghost.Replica) {
			copy := replica.Clone()
			frame.Changes = append(frame.Changes, mesh.ReplicaChange{ID: replica.View.ID, Replica: &copy})
		}
		indexed = f.visitIndexed(req, appendReplica)
		if !indexed {
			for _, replica := range f.views {
				if req.Matches(replica.View.Position, replica.View.Kind) {
					appendReplica(replica)
				}
			}
		}
	} else {
		frame.Base = req.After
		frame.Changes = f.delta(req)
	}
	slices.SortFunc(frame.Changes, compareChanges)
	return frame, indexed, nil
}

func (f *Feed) remember(entry publication) {
	if len(f.history) == 0 {
		return
	}
	slot := (f.start + f.count) % len(f.history)
	f.history[slot] = entry
	if f.count < len(f.history) {
		f.count++
	} else {
		f.start = (f.start + 1) % len(f.history)
	}
}

func (f *Feed) delta(req mesh.ReplicaRequest) []mesh.ReplicaChange {
	if req.After == f.sequence {
		return nil
	}
	latest := make(map[foundation.EntityID]revision)
	for skip := int(req.After - (f.sequence - uint64(f.count))); skip < f.count; skip++ {
		entry := f.history[(f.start+skip)%len(f.history)]
		for _, change := range entry.changes {
			if previous, seen := latest[change.id]; seen {
				change.before, change.beforeKind, change.hadBefore = previous.before, previous.beforeKind, previous.hadBefore
			}
			latest[change.id] = change
		}
	}
	var changes []mesh.ReplicaChange
	for id, change := range latest {
		switch {
		case change.hasAfter && req.Matches(change.after.View.Position, change.after.View.Kind):
			copy := change.after.Clone()
			changes = append(changes, mesh.ReplicaChange{ID: id, Replica: &copy})
		case change.hadBefore && req.Matches(change.before, change.beforeKind):
			changes = append(changes, mesh.ReplicaChange{ID: id})
		}
	}
	return changes
}
