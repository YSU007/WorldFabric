package authority

import (
	"context"
	"errors"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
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
	if !ascending.remember(1, cachedWorkRow{size: baseWorkCacheBytes}) ||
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

func TestWorkIndexV2ExpandedColdRowsAndMarkerInvalidation(t *testing.T) {
	ctx := context.Background()
	store, defaults, owner, _ := tickWorkFixture(t, true)
	expanded, err := store.EnsureRevisionedWorkIndexWithCacheRows(ctx, mesh.MaxWorkCacheRows)
	if err != nil {
		t.Fatal(err)
	}
	const count = maxWorkCacheRows + 1
	spec := entity.Spec{Kind: "city", Position: foundation.Vec2{X: 1},
		Components: map[string]entity.Component{"owner": {Data: []byte("original")}}}
	var last Record
	for range count {
		last, err = store.Create(ctx, owner, spec)
		if err != nil {
			t.Fatal(err)
		}
	}

	sample := func(index *WorkIndex, exactRequests int) WorkSnapshot {
		t.Helper()
		work, _, stats, err := index.ListForTick(ctx, owner, false)
		if err != nil {
			t.Fatal(err)
		}
		if len(work.Records) != count || len(work.Indexed) != count || stats.MarkerRows != count ||
			stats.CanonicalRequests != exactRequests {
			t.Fatalf("records=%d indexed=%d markers=%d exact requests=%d, want %d/%d/%d/%d",
				len(work.Records), len(work.Indexed), stats.MarkerRows, stats.CanonicalRequests,
				count, count, count, exactRequests)
		}
		return work
	}
	const coldRequests = (count + authoritykv.MaxReadBatch - 1) / authoritykv.MaxReadBatch
	sample(defaults, coldRequests)
	sample(defaults, 1)
	sample(expanded, coldRequests)
	warm := sample(expanded, 0)
	cached := warm.Records[count-1]
	if cached.Authority != last.Authority || cached.Revision != last.Revision {
		t.Fatal("record beyond the default limit was not retained under the same authority")
	}
	// Borrowers of a cache hit may mutate their copies.
	cached.State.Components["owner"].Data[0] = 'x'
	unchanged := sample(expanded, 0)
	if got := string(unchanged.Records[count-1].State.Components["owner"].Data); got != "original" {
		t.Fatalf("cache hit leaked a borrower mutation: %q", got)
	}

	updated, err := entity.Restore(last.State)
	if err != nil {
		t.Fatal(err)
	}
	if err := updated.Apply(entity.Command{Target: last.Authority.Entity, Kind: entity.SetComponent,
		Key: "owner", Component: entity.Component{Data: []byte("next")}}); err != nil {
		t.Fatal(err)
	}
	committed, err := store.Commit(ctx, owner, last, Update{State: updated.Snapshot()})
	if err != nil {
		t.Fatal(err)
	}
	after := sample(expanded, 1)
	loaded := after.Records[count-1]
	if loaded.Authority != last.Authority || loaded.Revision != committed.Revision || loaded.Revision <= cached.Revision ||
		string(loaded.State.Components["owner"].Data) != "next" {
		t.Fatal("new marker did not require a canonical refresh of the expanded cache")
	}
	sample(expanded, 0)
}

func TestWorkCacheRetainsIndependentBoundOnEncodedBytes(t *testing.T) {
	for _, test := range []struct{ rows, bytes int }{
		{0, 16 << 20}, {16_384, 16 << 20}, {32_768, 16 << 20},
		{32_769, (16 << 20) + 512}, {65_536, 32 << 20},
		{mesh.MaxWorkCacheRows - 1, (64 << 20) - 512}, {mesh.MaxWorkCacheRows, 64 << 20},
	} {
		cache := workCache{rowLimit: test.rows}
		if cache.remember(1, cachedWorkRow{size: test.bytes + 1}) ||
			!cache.remember(1, cachedWorkRow{size: test.bytes}) ||
			cache.remember(2, cachedWorkRow{size: 1}) || cache.bytes != test.bytes {
			t.Fatalf("rows=%d admitted records outside its %d byte budget", test.rows, test.bytes)
		}
	}
}
