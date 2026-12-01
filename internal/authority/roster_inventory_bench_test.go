package authority

import (
	"context"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

type fixedRosterBenchBackend struct {
	*stickyDeltaTestBackend
	revision int64
}

func (b *fixedRosterBenchBackend) GetManyWithIdentity(ctx context.Context, keys []string) (authoritykv.IdentifiedSnapshot, error) {
	if b.revision == 0 {
		return b.stickyDeltaTestBackend.GetManyWithIdentity(ctx, keys)
	}
	values, err := b.Memory.GetMany(ctx, keys)
	return authoritykv.IdentifiedSnapshot{Values: values, Revision: b.revision, ClusterID: testStickyCluster}, err
}

func BenchmarkStampedStableInventory(b *testing.B) {
	ctx := context.Background()
	backend := &fixedRosterBenchBackend{stickyDeltaTestBackend: &stickyDeltaTestBackend{Memory: authoritykv.NewMemory()}}
	store, err := OpenStickyMotionPageGuardTopologyV2WideWithRosterStamp(ctx, backend, "stable-inventory-bench", stickyBoundaryShape(), nil)
	if err != nil {
		b.Fatal(err)
	}
	index, err := store.EnsureRevisionedWorkIndexWithCacheRows(ctx, 16384)
	if err != nil {
		b.Fatal(err)
	}
	member := testMember("one", "west", "bench-west")
	if err := store.Attach(ctx, member); err != nil {
		b.Fatal(err)
	}
	const population = 11875
	spec := entity.Spec{Kind: "stationary", Position: foundation.Vec2{X: 2},
		Components: map[string]entity.Component{"name": {Data: []byte("cold inventory"), Public: true}}}
	for range population {
		if _, err := store.Create(ctx, memberIdentity(member), spec); err != nil {
			b.Fatal(err)
		}
	}
	_, backend.revision, err = backend.Memory.ListRevision(ctx, "")
	if err != nil {
		b.Fatal(err)
	}
	if _, _, _, err := index.ListForCompactMotionWorkerTick(ctx, member, true); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for range b.N {
		rows, _, stats, err := index.ListForCompactMotionWorkerTick(ctx, member, true)
		if err != nil || len(rows.Records) != population || stats.MarkerRosterStampProofs != 1 || stats.CanonicalRequests != 0 {
			b.Fatalf("steady inventory sample has %d rows, stats=%+v, err=%v", len(rows.Records), stats, err)
		}
	}
}
