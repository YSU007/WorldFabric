package authority

import (
	"context"
	"errors"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

func TestWorkIndexRevalidatesColdRowsAndCapturesNewMotion(t *testing.T) {
	ctx := context.Background()
	kv := &observedWorkKV{Memory: authoritykv.NewMemory()}
	store, owner, _ := setupTopology(t, kv)
	index := openWorkIndex(t, store)
	cold, err := store.Create(ctx, owner, entity.Spec{
		Kind: "cold", Position: foundation.Vec2{X: 2}, Components: map[string]entity.Component{"stable": {Data: []byte{7}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	id := cold.Authority.Entity
	first := wantWork(t, index, owner.Node, id)
	first.Records[0].State.Components["stable"].Data[0] = 9
	delete(first.Records[0].State.Components, "stable")
	kv.rowReads = 0
	second := wantWork(t, index, owner.Node, id)
	if kv.changedReads != 1 || kv.rowReads != 0 || second.Records[0].State.Components["stable"].Data[0] != 7 {
		t.Fatalf("cold sample reused aliased state or reloaded payload: %d/%d %+v", kv.changedReads, kv.rowReads, second)
	}

	// A canonical mutation after the membership snapshot must still be seen.
	kv.beforeChanged = func() {
		state := cold.State
		state.Version++
		state.Velocity.X = 1
		cold, err = store.Commit(ctx, owner, cold, Update{State: state})
		if err != nil {
			t.Fatal(err)
		}
	}
	updated := wantWork(t, index, owner.Node, id)
	_, cached := index.cached.Load().rows[id]
	if updated.Revision >= cold.Revision || updated.Records[0].State.Velocity.X != 1 || cached {
		t.Fatalf("missed a change after membership read or retained motion: %+v", updated)
	}
	writer, err := store.PrepareMotion(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	moved, err := writer.Commit(ctx, updated.Records, time.Now(), time.Second)
	if err != nil || len(moved) != 1 || moved[0].State.Position.X != 3 {
		t.Fatalf("filtered changed read lacks motion provenance: %+v %v", moved, err)
	}
}

func TestWorkIndexRejectsMissingCachedCanonicalRow(t *testing.T) {
	ctx := context.Background()
	kv := authoritykv.NewMemory()
	store, owner, _ := setupTopology(t, kv)
	index := openWorkIndex(t, store)
	cold := createAt(t, store, owner, 2)
	wantWork(t, index, owner.Node, cold.Authority.Entity)
	// A canonical physical delete cannot be issued through the engine.
	if ok, err := kv.Transact(ctx, nil, []authoritykv.Write{{Key: store.recordKey(cold.Authority.Entity), Delete: true}}); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if _, err := index.List(ctx, owner.Node, true); !errors.Is(err, ErrWorkIndexSchema) {
		t.Fatalf("cached canonical key absence = %v", err)
	}
}

func TestWorkIndexCacheKeepsLatestRevisionAndBoundsRetainedPayload(t *testing.T) {
	index := &WorkIndex{}
	ascending := &workCache{node: "owner", revision: 10}
	if !ascending.remember(1, cachedWorkRow{size: maxWorkCacheBytes}) ||
		ascending.remember(2, cachedWorkRow{size: 1}) {
		t.Fatal("payload budget did not bound the cache")
	}
	for i := 2; i <= maxWorkCacheRows; i++ {
		if !ascending.remember(foundation.EntityID(i), cachedWorkRow{}) {
			t.Fatal("cache reached its row limit early")
		}
	}
	if ascending.remember(maxWorkCacheRows+1, cachedWorkRow{}) {
		t.Fatal("cache exceeded its row limit")
	}
	index.publishCache(ascending)
	index.publishCache(&workCache{node: "owner", revision: 9})
	if current := index.cached.Load(); current != ascending {
		t.Fatalf("older reader overwrote revision %d", ascending.revision)
	}
}
