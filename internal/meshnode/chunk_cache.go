package meshnode

import (
	"container/list"
	"context"
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

const maxCachedChunks = 1024

type cachedChunk struct {
	chunk world.Chunk
	proof authority.ChunkReadProof
}

// A cached payload is immutable and is served only after a linearizable
// proof. No cache lock is held across storage I/O.
type chunkCache struct {
	mu       sync.Mutex
	byID     map[world.ChunkID]*list.Element
	lru      list.List
	bytes    int
	maxBytes int
	hits     atomic.Uint64
	loads    atomic.Uint64
}

func newChunkCache(maxBytes int) *chunkCache {
	return &chunkCache{byID: make(map[world.ChunkID]*list.Element), maxBytes: maxBytes}
}

func (c *chunkCache) read(ctx context.Context, store *authority.Store, cfg mesh.Config, id world.ChunkID) (world.Chunk, bool, error) {
	if c == nil {
		return store.ReadChunk(ctx, cfg, id)
	}
	old := c.get(id)
	var proof authority.ChunkReadProof
	if old != nil {
		proof = old.proof
	}
	result, err := store.ReadChunkWithProof(ctx, cfg, id, proof)
	if err != nil {
		return world.Chunk{}, false, err
	}
	if result.Unchanged {
		c.touch(id, old)
		c.hits.Add(1)
		return old.chunk, true, nil
	}
	c.loads.Add(1)
	var next *cachedChunk
	if result.Found && result.Proof.Valid() {
		next = &cachedChunk{chunk: result.Chunk, proof: result.Proof}
	}
	c.update(id, old, next)
	return result.Chunk, result.Found, nil
}

func (c *chunkCache) get(id world.ChunkID) *cachedChunk {
	c.mu.Lock()
	defer c.mu.Unlock()
	if item := c.byID[id]; item != nil {
		return item.Value.(*cachedChunk)
	}
	return nil
}

func (c *chunkCache) touch(id world.ChunkID, captured *cachedChunk) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if item := c.byID[id]; item != nil && item.Value == captured {
		c.lru.MoveToFront(item)
	}
}

func (c *chunkCache) update(id world.ChunkID, captured, next *cachedChunk) {
	c.mu.Lock()
	defer c.mu.Unlock()
	item := c.byID[id]
	if (item == nil && captured != nil) || (item != nil && item.Value != captured) {
		// A concurrent read replaced or evicted our hint.
		return
	}
	if item != nil {
		c.remove(item)
	}
	if next == nil || len(next.chunk.Data) > c.maxBytes {
		return
	}
	for c.lru.Len() >= maxCachedChunks || c.bytes+len(next.chunk.Data) > c.maxBytes {
		c.remove(c.lru.Back())
	}
	c.byID[id] = c.lru.PushFront(next)
	c.bytes += len(next.chunk.Data)
}

func (c *chunkCache) remove(item *list.Element) {
	chunk := item.Value.(*cachedChunk).chunk
	delete(c.byID, chunk.ID)
	c.bytes -= len(chunk.Data)
	c.lru.Remove(item)
}

func (c *chunkCache) writeMetrics(out io.Writer) {
	c.mu.Lock()
	entries, bytes := c.lru.Len(), c.bytes
	c.mu.Unlock()
	fmt.Fprintf(out, "# HELP dwe_world_chunk_cache_entries Number of retained chunk payloads.\n# TYPE dwe_world_chunk_cache_entries gauge\ndwe_world_chunk_cache_entries %d\n", entries)
	fmt.Fprintf(out, "# HELP dwe_world_chunk_cache_bytes Number of payload bytes held by the chunk cache.\n# TYPE dwe_world_chunk_cache_bytes gauge\ndwe_world_chunk_cache_bytes %d\n", bytes)
	fmt.Fprintf(out, "# HELP dwe_world_chunk_cache_hits_total Chunk reads revalidated without fetching a payload.\n# TYPE dwe_world_chunk_cache_hits_total counter\ndwe_world_chunk_cache_hits_total %d\n", c.hits.Load())
	fmt.Fprintf(out, "# HELP dwe_world_chunk_cache_loads_total Successful store reads without an unchanged chunk proof.\n# TYPE dwe_world_chunk_cache_loads_total counter\ndwe_world_chunk_cache_loads_total %d\n", c.loads.Load())
}
