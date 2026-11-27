package meshnode

import (
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
)

func TestChunkCacheBoundsAndConcurrentRefresh(t *testing.T) {
	chunk := func(x int64, data string) *cachedChunk {
		return &cachedChunk{chunk: world.Chunk{
			ID: world.ChunkID{GridCoord: foundation.GridCoord{X: x}}, Data: []byte(data),
		}}
	}
	c := newChunkCache(8)
	a, b, d := chunk(0, "aaaa"), chunk(1, "bbbb"), chunk(2, "ddd")
	for _, item := range []*cachedChunk{a, b} {
		c.update(item.chunk.ID, nil, item)
	}
	c.touch(a.chunk.ID, a)
	c.update(d.chunk.ID, nil, d)
	if c.get(a.chunk.ID) != a || c.get(b.chunk.ID) != nil || c.get(d.chunk.ID) != d || c.bytes != 7 {
		t.Fatal("cache retained outside its byte budget or did not honor recency")
	}

	replacement := chunk(0, "new")
	c.update(replacement.chunk.ID, a, replacement)
	c.update(a.chunk.ID, a, a) // An older in-flight read may finish last.
	c.touch(a.chunk.ID, a)
	if c.get(a.chunk.ID) != replacement || c.bytes != 6 {
		t.Fatal("an older in-flight result replaced the newer hint")
	}
	oversized := chunk(0, "012345678")
	c.update(oversized.chunk.ID, replacement, oversized)
	if c.get(a.chunk.ID) != nil || c.bytes != 3 {
		t.Fatal("a larger updated payload retained a stale hint or exceeded the budget")
	}

	empty := newChunkCache(1)
	for i := range maxCachedChunks + 1 {
		item := chunk(int64(i), "")
		empty.update(item.chunk.ID, nil, item)
	}
	if empty.lru.Len() != maxCachedChunks || len(empty.byID) != maxCachedChunks || empty.bytes != 0 ||
		empty.get(a.chunk.ID) != nil {
		t.Fatal("zero-byte entries evaded the count budget")
	}
}
