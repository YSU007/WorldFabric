package authority

import (
	"context"
	"net/http"
	"os"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// BenchmarkNativeCreateGuards compares the etcd read path with the exact
// point-read fallback using identical create, write CAS and readback code.
func BenchmarkNativeCreateGuards(b *testing.B) {
	endpoint := os.Getenv("DWE_BENCH_ETCD")
	if endpoint == "" {
		b.Skip("DWE_BENCH_ETCD points at an isolated etcd test process")
	}
	b.Run("point", func(b *testing.B) { benchmarkCreateGuards(b, endpoint, false) })
	b.Run("batch", func(b *testing.B) { benchmarkCreateGuards(b, endpoint, true) })
}

type unscopedCreateStore struct{ authoritykv.Store }

func benchmarkCreateGuards(b *testing.B, endpoint string, batch bool) {
	b.Helper()
	b.StopTimer()
	ctx := context.Background()
	transport := new(countedScanHTTP)
	kv, err := authoritykv.NewEtcd([]string{endpoint}, &http.Client{Transport: transport})
	if err != nil {
		b.Fatal(err)
	}
	suffix, err := newFence()
	if err != nil {
		b.Fatal(err)
	}
	store, err := New(kv, "native-create-guards-"+suffix)
	if err != nil {
		b.Fatal(err)
	}
	member := testMember("one", "west", "bench")
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 10, Y: 10}}
	if _, err := store.EnsureTopology(ctx, bounds, []mesh.Assignment{{Cell: member.Cell, Node: member.Node, Bounds: bounds}}); err != nil {
		b.Fatal(err)
	}
	if err := store.Attach(ctx, member); err != nil {
		b.Fatal(err)
	}
	wantRanges, wantTransactions := 4, 1
	if batch {
		wantRanges, wantTransactions = 1, 2
	} else {
		store.kv = unscopedCreateStore{kv}
	}
	actor := memberIdentity(member)
	spec := entity.Spec{Kind: "resource", Position: foundation.Vec2{X: 2, Y: 3}}
	*transport = countedScanHTTP{}
	b.ReportAllocs()
	b.ResetTimer()
	b.StartTimer()
	for i := range b.N {
		record, err := store.Create(ctx, actor, spec)
		if err != nil || record.Revision <= 0 || record.Authority.Entity != foundation.EntityID(i+1) ||
			identity(record.Authority) != actor || record.State.Position != spec.Position {
			b.Fatalf("create %d: id=%d revision=%d err=%v", i, record.Authority.Entity, record.Revision, err)
		}
	}
	b.StopTimer()
	if transport.ranges != wantRanges*b.N || transport.transactions != wantTransactions*b.N {
		b.Fatalf("expected %d ranges and %d txns per successful create, saw %d ranges and %d txns for %d creates",
			wantRanges, wantTransactions, transport.ranges, transport.transactions, b.N)
	}
	b.ReportMetric(float64(transport.ranges)/float64(b.N), "range/op")
	b.ReportMetric(float64(transport.transactions)/float64(b.N), "txn/op")
}
