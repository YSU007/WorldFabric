package world_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
)

func TestChunkVersionAndIsolation(t *testing.T) {
	ctx := context.Background()
	s := setup(t)
	id, err := s.ChunkAt(foundation.Vec2{X: 63.5, Y: -63.5})
	if err != nil {
		t.Fatal(err)
	}
	outside := id
	outside.X++
	if _, err := s.WriteChunk(ctx, outside, 0, nil); !errors.Is(err, world.ErrChunkScope) {
		t.Fatalf("chunk at exclusive edge = %v", err)
	}
	if _, ok := s.ReadChunk(id); ok {
		t.Fatal("unwritten chunk returned data")
	}
	data := []byte{42}
	ver, err := s.WriteChunk(ctx, id, 0, data)
	if err != nil || ver != 1 {
		t.Fatalf("create chunk = %d, %v", ver, err)
	}
	data[0] = 0
	got, ok := s.ReadChunk(id)
	if !ok || got.ID != id || got.Version != 1 || len(got.Data) != 1 || got.Data[0] != 42 {
		t.Fatalf("chunk = %+v, %t", got, ok)
	}
	got.Data[0] = 0
	if observed, err := s.WriteChunk(ctx, id, 0, nil); observed != 1 || !errors.Is(err, world.ErrChunkVersion) {
		t.Fatalf("stale write = %d, %v", observed, err)
	}
	got, _ = s.ReadChunk(id)
	if got.Data[0] != 42 {
		t.Fatal("copy or version isolation failed")
	}

	results := make(chan error, 2)
	var workers sync.WaitGroup
	for range cap(results) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			_, err := s.WriteChunk(ctx, id, 1, []byte{12})
			results <- err
		}()
	}
	workers.Wait()
	close(results)
	var succeeded, rejected int
	for err := range results {
		switch {
		case err == nil:
			succeeded++
		case errors.Is(err, world.ErrChunkVersion):
			rejected++
		default:
			t.Fatal(err)
		}
	}
	got, _ = s.ReadChunk(id)
	if succeeded != 1 || rejected != 1 || got.Version != 2 || got.Data[0] != 12 {
		t.Fatalf("CAS results: %d successful, %d rejected, chunk %+v", succeeded, rejected, got)
	}
}
