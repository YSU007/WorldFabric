package meshreplica

import (
	"container/list"
	"context"
	"encoding/binary"
	"math"
	"sync"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/protocol/mesh"
)

// Cache shares a regional copy and one in-flight fetch among observers of the
// same source and exact bounds. Entries are evicted by use, with active fetches
// pinned until they complete.
type Cache struct {
	mu      sync.Mutex
	limit   int
	maxAge  time.Duration
	entries map[regionKey]*list.Element
	use     list.List
}

type regionKey struct {
	source     string
	bounds     foundation.Bounds
	globalKind string
	regions    string
	coverage   chunkCoverageKey
}

type chunkCoverageKey struct {
	origin        foundation.GridCoord
	width, height uint32
	size          float64
	bits          string
}

func coverageKey(coverage *interest.ChunkCoverage) chunkCoverageKey {
	if coverage == nil {
		return chunkCoverageKey{}
	}
	return chunkCoverageKey{
		origin: coverage.Origin, size: coverage.Size,
		width: coverage.Width, height: coverage.Height, bits: string(coverage.Bits),
	}
}

type cacheEntry struct {
	key        regionKey
	view       *regionView
	refreshed  time.Time
	forceReset bool
	active     *fetchResult
}

type fetchResult struct {
	done chan struct{}
	view *regionView
	err  error
}

// NewCache limits the number of tracked regions. A positive maxAge serves a
// recent successful result without a network call. A nonpositive maxAge always
// refreshes, still reusing the previous cursor and concurrent fetch.
func NewCache(limit int, maxAge time.Duration) *Cache {
	return &Cache{limit: limit, maxAge: maxAge, entries: make(map[regionKey]*list.Element)}
}

// Pull requires a key scoped to the remote node, incarnation, and cell.
// Fetch should honor ctx. The first caller's context governs a shared fetch;
// other callers can cancel their own waits independently.
func (c *Cache) Pull(ctx context.Context, key string, bounds foundation.Bounds,
	fetch func(context.Context, mesh.ReplicaRequest) (mesh.ReplicaFrame, error),
) ([]ghost.Replica, error) {
	return c.PullSelected(ctx, key, mesh.ReplicaRequest{Bounds: bounds}, fetch)
}

// PullSelected shares a feed cursor only for the same candidate shape.
func (c *Cache) PullSelected(ctx context.Context, key string, selection mesh.ReplicaRequest,
	fetch func(context.Context, mesh.ReplicaRequest) (mesh.ReplicaFrame, error),
) ([]ghost.Replica, error) {
	if key == "" || !selection.ValidSelection() || fetch == nil {
		return nil, ErrInvalidRequest
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	return c.pullSelected(ctx, selectedRegionKey(key, selection), selection, nil, fetch)
}

func selectedRegionKey(key string, selection mesh.ReplicaRequest) regionKey {
	return regionKey{
		source: key, bounds: selection.Bounds, globalKind: selection.GlobalKind,
		regions: regionListKey(selection.Regions), coverage: coverageKey(selection.ChunkCoverage),
	}
}

func (c *Cache) pullSelected(ctx context.Context, region regionKey, selection mesh.ReplicaRequest, retained *cacheEntry,
	fetch func(context.Context, mesh.ReplicaRequest) (mesh.ReplicaFrame, error),
) ([]ghost.Replica, error) {
	c.mu.Lock()
	entry := retained
	if retained == nil {
		var err error
		entry, err = c.lookup(region)
		if err != nil {
			c.mu.Unlock()
			return nil, err
		}
	} else if current := c.entries[region]; current == nil || current.Value != retained {
		c.mu.Unlock()
		return nil, ErrObservationStale
	}
	if active := entry.active; active != nil {
		c.mu.Unlock()
		return active.wait(ctx)
	}
	previous := entry.view
	if !entry.forceReset && previous != nil && c.maxAge > 0 && time.Since(entry.refreshed) < c.maxAge {
		c.mu.Unlock()
		return previous.copyReplicas(), nil
	}
	req := mesh.ReplicaRequest{
		Bounds: selection.Bounds, GlobalKind: selection.GlobalKind,
		Regions: selection.Regions, ChunkCoverage: selection.ChunkCoverage,
	}
	if previous != nil && !entry.forceReset {
		req.Generation, req.After = previous.generation, previous.sequence
	}
	active := &fetchResult{done: make(chan struct{})}
	entry.active = active
	c.mu.Unlock()

	frame, err := fetch(ctx, req)
	invalidFrame := false
	var next *regionView
	if err == nil {
		next, err = applyFrame(previous, req, frame)
		invalidFrame = err != nil
		if err == nil && retained != nil && (frame.Reset || len(frame.Changes) != 0) && !next.retainedSizeOK() {
			err = ErrObservationLimit
		}
	}

	c.mu.Lock()
	if current := c.entries[region]; retained != nil && (current == nil || current.Value != retained) {
		err, next = ErrObservationStale, nil
	} else if retained != nil && ctx.Err() != nil {
		err, next = ctx.Err(), nil
	}
	if err == nil {
		entry.view = next
		entry.refreshed = time.Now()
		entry.forceReset = false
	} else if invalidFrame {
		// Keep the last validated baseline for monotonicity checks and ask
		// for a fresh snapshot on the next attempt.
		entry.forceReset = true
	}
	active.view, active.err = next, err
	entry.active = nil
	close(active.done)
	c.mu.Unlock()

	if err != nil {
		return nil, err
	}
	return next.copyReplicas(), nil
}

func regionListKey(regions []foundation.Bounds) string {
	if len(regions) == 0 {
		return ""
	}
	key := make([]byte, 0, len(regions)*4*8)
	for _, region := range regions {
		for _, coord := range [4]float64{region.Min.X, region.Min.Y, region.Max.X, region.Max.Y} {
			key = binary.LittleEndian.AppendUint64(key, math.Float64bits(coord))
		}
	}
	return string(key)
}

func (c *Cache) lookup(key regionKey) (*cacheEntry, error) {
	if existing := c.entries[key]; existing != nil {
		c.use.MoveToFront(existing)
		return existing.Value.(*cacheEntry), nil
	}
	if c.limit <= 0 {
		return nil, ErrCacheCapacity
	}
	if len(c.entries) == c.limit {
		found := false
		for node := c.use.Back(); node != nil; node = node.Prev() {
			candidate := node.Value.(*cacheEntry)
			if candidate.active == nil {
				delete(c.entries, candidate.key)
				c.use.Remove(node)
				found = true
				break
			}
		}
		if !found {
			return nil, ErrCacheCapacity
		}
	}
	entry := &cacheEntry{key: key}
	c.entries[key] = c.use.PushFront(entry)
	return entry, nil
}

func (f *fetchResult) wait(ctx context.Context) ([]ghost.Replica, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-f.done:
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if f.err != nil {
			return nil, f.err
		}
		return f.view.copyReplicas(), nil
	}
}

// ReplicaCount counts cached entries, including separate regional copies.
func (c *Cache) ReplicaCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	var matches int
	for _, element := range c.entries {
		if view := element.Value.(*cacheEntry).view; view != nil {
			matches += len(view.views)
		}
	}
	return matches
}
