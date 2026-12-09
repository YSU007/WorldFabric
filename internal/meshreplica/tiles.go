package meshreplica

import (
	"context"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/internal/ctxlock"
)

// EnableTileIndex attaches the optional counter before this Feed is published.
func (f *Feed) EnableTileIndex(bounds foundation.Bounds, depth uint8) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sequence != 0 || f.tiles != nil || depth == 0 {
		return ErrInvalidFeed
	}
	index, err := spatial.NewTileIndex(bounds, depth)
	if err != nil {
		return err
	}
	f.tiles, f.tileDepth = index, depth
	return nil
}

type TilePublication struct {
	spatial.TilePage
	Sequence  uint64
	SampledAt time.Time
}

func (f *Feed) SpatialTiles(ctx context.Context, query spatial.TileRange) (TilePublication, error) {
	if err := ctxlock.RLock(ctx, &f.mu); err != nil {
		return TilePublication{}, err
	}
	defer f.mu.RUnlock()
	if f.tiles == nil {
		return TilePublication{}, spatial.ErrTilesDisabled
	}
	if err := query.Validate(f.tileDepth); err != nil {
		return TilePublication{}, err
	}
	page := f.tiles.Observe(query)
	if page.EntityCount != uint64(len(f.views)) {
		return TilePublication{}, ErrInvalidFeed
	}
	return TilePublication{TilePage: page, Sequence: f.sequence, SampledAt: time.Now().UTC()}, ctx.Err()
}

// ActiveSpatialTiles samples the local publication index without building a page.
func (f *Feed) ActiveSpatialTiles(ctx context.Context) (int, time.Time, bool) {
	if err := ctxlock.RLock(ctx, &f.mu); err != nil {
		return 0, time.Time{}, false
	}
	defer f.mu.RUnlock()
	if f.tiles == nil || f.tiles.Count() != uint64(len(f.views)) {
		return 0, time.Time{}, false
	}
	return f.tiles.ActiveTiles(), time.Now().UTC(), true
}

// The same accepted changes update the feed and its tile counters under f.mu.
// Boundary ghosts are held by the subscriber cache and never enter this feed.
func (f *Feed) updateTiles(changes []revision) {
	index := f.tiles
	for _, change := range changes {
		next := change.after.View.Position
		if change.hadBefore && change.hasAfter && change.before == next {
			continue
		}
		before := change.hadBefore && index.Contains(change.before)
		after := change.hasAfter && index.Contains(next)
		switch {
		case before && after:
			index.Move(index.Leaf(change.before), index.Leaf(next))
		case before:
			index.Remove(index.Leaf(change.before))
		case after:
			index.Add(index.Leaf(next))
		}
	}
}
