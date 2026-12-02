package meshreplica

import (
	"cmp"
	"math/bits"
	"slices"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/protocol/mesh"
)

// candidateIndex is derived from Feed.views and protected by the same lock.
type candidateIndex struct {
	grid *spatial.Grid
	size float64
	kind map[string]map[foundation.EntityID]struct{}
}

// NewIndexedFeed maintains a spatial and kind index for selective snapshots.
func NewIndexedFeed(generation string, historyLimit int, gridSize float64) (*Feed, error) {
	grid, err := spatial.NewGrid(gridSize)
	if err != nil {
		return nil, err
	}
	feed := NewFeed(generation, historyLimit)
	feed.candidates = &candidateIndex{grid: grid, size: gridSize, kind: make(map[string]map[foundation.EntityID]struct{})}
	return feed, nil
}

func (f *Feed) updateCandidates(changes ...revision) {
	if f.candidates == nil {
		return
	}
	for _, change := range changes {
		if err := f.candidates.update(change); err != nil {
			// Replica positions may be valid but outside the chosen grid's
			// coordinate range. Retain complete selection and publication.
			f.candidates = nil
			return
		}
	}
}

func (c *candidateIndex) update(change revision) error {
	id := change.id
	switch {
	case !change.hasAfter:
		if err := c.grid.Remove(id); err != nil {
			return err
		}
	case !change.hadBefore:
		if err := c.grid.Insert(id, change.after.View.Position); err != nil {
			return err
		}
	case change.before != change.after.View.Position:
		if err := c.grid.Move(id, change.after.View.Position); err != nil {
			return err
		}
	}

	if change.hadBefore && (!change.hasAfter || change.beforeKind != change.after.View.Kind) {
		delete(c.kind[change.beforeKind], id)
		if len(c.kind[change.beforeKind]) == 0 {
			delete(c.kind, change.beforeKind)
		}
	}
	if change.hasAfter && (!change.hadBefore || change.beforeKind != change.after.View.Kind) {
		kind := change.after.View.Kind
		if c.kind[kind] == nil {
			c.kind[kind] = make(map[foundation.EntityID]struct{})
		}
		c.kind[kind][id] = struct{}{}
	}
	return nil
}

func (c *candidateIndex) query(req mesh.ReplicaRequest, budget int) ([]foundation.EntityID, bool) {
	boxes := req.Regions
	if len(boxes) == 0 {
		boxes = []foundation.Bounds{req.Bounds}
	}
	ids, ok := c.grid.QueryBuckets(nil, boxes...)
	if ok || req.ChunkCoverage == nil || req.ChunkCoverage.Size != c.size {
		return ids, ok
	}
	return c.queryMask(req.Bounds, req.ChunkCoverage, budget)
}

// When the coverage uses the same grid, a sparse mask with a large envelope
// can query only the marked buckets. Validated masks have bounded byte length.
func (c *candidateIndex) queryMask(bounds foundation.Bounds, mask *interest.ChunkCoverage,
	budget int,
) ([]foundation.EntityID, bool) {
	lo, loErr := foundation.LocateGrid(bounds.Min, c.size)
	hi, hiErr := foundation.LocateGrid(bounds.Max, c.size)
	if loErr != nil || hiErr != nil {
		return nil, false
	}
	var ids []foundation.EntityID
	width := int64(mask.Width)
	for i, row := range mask.Bits {
		for row != 0 {
			index := int64(i*8 + bits.TrailingZeros8(row))
			row &= row - 1
			x, y := mask.Origin.X+index%width, mask.Origin.Y+index/width
			if x < lo.X || x > hi.X || y < lo.Y || y > hi.Y {
				continue
			}
			before := len(ids)
			ids = c.grid.QueryBucket(ids, foundation.GridCoord{X: x, Y: y})
			budget -= 1 + len(ids) - before
			if budget < 0 {
				return nil, false
			}
		}
	}
	return ids, true
}

// visitIndexed requires f.mu. The index supplies candidate IDs; Matches
// remains the final check for spatial bounds and Chunk masks.
func (f *Feed) visitIndexed(req mesh.ReplicaRequest, visit func(ghost.Replica)) bool {
	if f.candidates == nil {
		return false
	}
	ids, ok := f.candidates.query(req, len(f.views))
	if !ok {
		return false
	}
	for _, id := range ids {
		replica := f.views[id]
		if replica.View.Kind != req.GlobalKind && req.Matches(replica.View.Position, replica.View.Kind) {
			visit(replica)
		}
	}
	// A global kind is selected regardless of its stored position.
	// Matching grid rows for this kind were skipped above.
	for id := range f.candidates.kind[req.GlobalKind] {
		visit(f.views[id])
	}
	return true
}

// IndexedSelection reads detached replicas from one indexed publication,
// ordered by entity ID. A false result requires the caller's regular query.
func (f *Feed) IndexedSelection(req mesh.ReplicaRequest) ([]ghost.Replica, bool, error) {
	if !req.ValidSelection() {
		return nil, false, ErrInvalidRequest
	}
	f.mu.RLock()
	if f.generation == "" {
		f.mu.RUnlock()
		return nil, false, ErrInvalidFeed
	}
	var rows []ghost.Replica
	indexed := f.visitIndexed(req, func(replica ghost.Replica) {
		rows = append(rows, replica.Clone())
	})
	f.mu.RUnlock()
	slices.SortFunc(rows, func(a, b ghost.Replica) int { return cmp.Compare(a.View.ID, b.View.ID) })
	return rows, indexed, nil
}
