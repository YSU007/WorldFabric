package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func chunkConfig() mesh.Config {
	return mesh.Config{
		World: "terrain", Space: "open",
		Bounds: topologyBounds, ChunkSize: 4,
	}
}

func newChunkStore(t *testing.T, kv authoritykv.Store, config mesh.Config) *Store {
	t.Helper()
	store, err := New(kv, Namespace(config.World, config.Space))
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func makeChunkID(config mesh.Config, x, y int64) world.ChunkID {
	return world.ChunkID{World: config.World, Space: config.Space, GridCoord: foundation.GridCoord{X: x, Y: y}}
}

func assertChunk(t *testing.T, store *Store, config mesh.Config, id world.ChunkID, version foundation.Version, data []byte) world.Chunk {
	t.Helper()
	chunk, found, err := store.ReadChunk(context.Background(), config, id)
	if err != nil || !found || chunk.ID != id || chunk.Version != version || !bytes.Equal(chunk.Data, data) {
		t.Fatalf("stored chunk has ID %v, version %d, %d bytes, found=%t, error=%v", chunk.ID, chunk.Version, len(chunk.Data), found, err)
	}
	return chunk
}

func TestChunkCASReconstructsAndCopiesBytes(t *testing.T) {
	ctx := context.Background()
	config := chunkConfig()
	kv := authoritykv.NewMemory()
	store := newChunkStore(t, kv, config)
	// This Chunk is partial on the lower world edge.
	id := makeChunkID(config, 4, -2)
	if _, found, err := store.ReadChunk(ctx, config, id); err != nil || found {
		t.Fatalf("unallocated chunk result = %t, %v", found, err)
	}

	data := []byte{0, 254, 3}
	version, err := store.WriteChunk(ctx, config, id, 0, data)
	if err != nil || version != 1 {
		t.Fatalf("create = version %d, %v", version, err)
	}
	data[0] = 99
	chunk := assertChunk(t, store, config, id, 1, []byte{0, 254, 3})
	chunk.Data[1] = 88

	reopened := newChunkStore(t, kv, config)
	assertChunk(t, reopened, config, id, 1, []byte{0, 254, 3})
	if version, err := reopened.WriteChunk(ctx, config, id, 0, []byte{0, 254, 3}); version != 1 || !errors.Is(err, world.ErrChunkVersion) {
		t.Fatalf("duplicate create = version %d, %v", version, err)
	}
	if version, err := reopened.WriteChunk(ctx, config, id, 1, nil); version != 2 || err != nil {
		t.Fatalf("replace = version %d, %v", version, err)
	}
	assertChunk(t, store, config, id, 2, nil)
	if _, err := store.Topology(ctx); !errors.Is(err, ErrNotFound) {
		t.Fatalf("map access initialized topology: %v", err)
	}
}

func TestChunkRejectsWrongScopeGridAndSize(t *testing.T) {
	ctx := context.Background()
	config := chunkConfig()
	kv := authoritykv.NewMemory()
	store := newChunkStore(t, kv, config)
	mismatchedWorld := config
	mismatchedWorld.World = "other/world"
	mismatchedSpace := config
	mismatchedSpace.Space = "other/space"
	scoped := makeChunkID(config, 0, 0)
	for _, bad := range []world.ChunkID{
		makeChunkID(mismatchedWorld, 0, 0),
		makeChunkID(mismatchedSpace, 0, 0),
		makeChunkID(config, 5, 0),
		makeChunkID(config, 0, -3),
	} {
		if _, found, err := store.ReadChunk(ctx, config, bad); found || !errors.Is(err, world.ErrChunkScope) {
			t.Fatalf("read wrongly scoped key %v = found %t, error %v", bad, found, err)
		}
		if _, err := store.WriteChunk(ctx, config, bad, 0, nil); !errors.Is(err, world.ErrChunkScope) {
			t.Fatalf("write wrongly scoped key %v = %v", bad, err)
		}
	}
	if _, err := store.WriteChunk(ctx, mismatchedWorld, makeChunkID(mismatchedWorld, 0, 0), 0, nil); !errors.Is(err, world.ErrChunkScope) {
		t.Fatalf("store accepted a different world configuration: %v", err)
	}
	if _, err := store.WriteChunk(ctx, config, scoped, 0, make([]byte, world.MaxChunkBytes+1)); !errors.Is(err, world.ErrChunkSize) {
		t.Fatalf("oversized chunk write error = %v", err)
	}
	if got, err := kv.List(ctx, store.prefix+"chunks/"); err != nil || len(got) != 0 {
		t.Fatalf("invalid data produced durable changes: count %d, %v", len(got), err)
	}
	if _, err := store.WriteChunk(ctx, config, scoped, 0, []byte("stable")); err != nil {
		t.Fatal(err)
	}

	resized := config
	resized.ChunkSize = 8
	if _, found, err := store.ReadChunk(ctx, resized, scoped); found || !errors.Is(err, world.ErrChunkScope) {
		t.Fatalf("changed chunk width was not rejected: %t, %v", found, err)
	}
	expanded := config
	expanded.Bounds.Max.X++
	if _, err := store.WriteChunk(ctx, expanded, scoped, 1, nil); !errors.Is(err, world.ErrChunkScope) {
		t.Fatalf("changed world bounds were not rejected: %v", err)
	}
	assertChunk(t, store, config, scoped, 1, []byte("stable"))
}

func TestChunkBinaryLimitFitsMeshEnvelopes(t *testing.T) {
	ctx := context.Background()
	config := chunkConfig()
	kv := authoritykv.NewMemory()
	store := newChunkStore(t, kv, config)
	id := makeChunkID(config, 0, 0)
	data := bytes.Repeat([]byte{0xfc}, world.MaxChunkBytes)
	if version, err := store.WriteChunk(ctx, config, id, 0, data); err != nil || version != 1 {
		t.Fatalf("max sized record wrote version %d, %v", version, err)
	}
	_, row := store.chunkKeys(id)
	value, exists, err := kv.Get(ctx, row)
	if err != nil || !exists || len(value.Data) != world.MaxChunkBytes+8 || !bytes.Equal(value.Data[8:], data) {
		t.Fatalf("binary storage length = %d, exists=%t, error=%v", len(value.Data), exists, err)
	}
	chunk := assertChunk(t, store, config, id, 1, data)
	for _, value := range []any{
		mesh.ChunkWriteRequest{ID: id, Data: data},
		mesh.ChunkReadResponse(chunk),
	} {
		wire, err := json.Marshal(value)
		if err != nil || len(wire) >= mesh.MaxBody {
			t.Fatalf("max sized mesh envelope = %d bytes, %v", len(wire), err)
		}
	}
}

func TestChunkCASRejectsConcurrentWriterAndReconcilesLostAcknowledgement(t *testing.T) {
	ctx := context.Background()
	config := chunkConfig()
	memory := authoritykv.NewMemory()
	kv := &testKV{Store: memory}
	store := newChunkStore(t, kv, config)
	other := newChunkStore(t, memory, config)
	id := makeChunkID(config, 1, 1)
	kv.arm(func() {
		if v, err := other.WriteChunk(ctx, config, id, 0, []byte("winner")); v != 1 || err != nil {
			t.Fatalf("concurrent winner = version %d, %v", v, err)
		}
	}, nil)
	if v, err := store.WriteChunk(ctx, config, id, 0, []byte("loser")); v != 1 || !errors.Is(err, world.ErrChunkVersion) {
		t.Fatalf("racing stale compare = version %d, %v", v, err)
	}

	kv.arm(nil, func(ok bool, err error) (bool, error) {
		if !ok || err != nil {
			t.Fatalf("expected committed operation before lost ACK: %t, %v", ok, err)
		}
		return false, authoritykv.ErrResultUnknown
	})
	if v, err := store.WriteChunk(ctx, config, id, 1, []byte("maybe")); v != 0 || !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("ambiguous result = version %d, %v", v, err)
	}
	assertChunk(t, other, config, id, 2, []byte("maybe"))
	if v, err := store.WriteChunk(ctx, config, id, 1, []byte("maybe")); v != 2 || !errors.Is(err, world.ErrChunkVersion) {
		t.Fatalf("replay after lost ACK = version %d, %v", v, err)
	}
}

func TestChunkSurvivesTopologyAndGridBootstrapRace(t *testing.T) {
	ctx := context.Background()
	config := chunkConfig()
	kv := &testKV{Store: authoritykv.NewMemory()}
	store := newChunkStore(t, kv, config)
	unwrapped := newChunkStore(t, kv.Store, config)
	left := testMember("one", "west", "first")
	right := testMember("two", "east", "second")
	for _, member := range []mesh.Member{left, right} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	config.Assignments = topologyAssignments(10, left.Node)
	if _, err := store.EnsureTopology(ctx, config.Bounds, config.Assignments); err != nil {
		t.Fatal(err)
	}
	id := makeChunkID(config, 2, 0)
	other := makeChunkID(config, 3, 0)
	kv.arm(func() {
		if v, err := unwrapped.WriteChunk(ctx, config, other, 0, []byte("old-east")); v != 1 || err != nil {
			t.Fatalf("competing first grid initialization = version %d, %v", v, err)
		}
	}, nil)
	if v, err := store.WriteChunk(ctx, config, id, 0, []byte("crosses-old-boundary")); v != 1 || err != nil {
		t.Fatalf("chunk write losing grid initialization race = version %d, %v", v, err)
	}
	config.Assignments = topologyAssignments(6, left.Node)
	if topo, err := store.ApplyTopology(ctx, mesh.TopologyPlan{ID: "move-boundary", ExpectedVersion: 1, Assignments: config.Assignments}); err != nil || topo.Version != 2 {
		t.Fatalf("committed topology = %+v, %v", topo, err)
	}
	reopened := newChunkStore(t, kv, config)
	assertChunk(t, reopened, config, id, 1, []byte("crosses-old-boundary"))
	assertChunk(t, reopened, config, other, 1, []byte("old-east"))
}
