package authority

import (
	"context"
	"net/http"
	"os"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// BenchmarkNativeRevisionHintRows times reads of acknowledged hot rows, with
// the same revisions available to both implementations under comparison.
func BenchmarkNativeRevisionHintRows(b *testing.B) {
	endpoint := os.Getenv("DWE_BENCH_ETCD")
	if endpoint == "" {
		b.Skip("DWE_BENCH_ETCD points at isolated etcd voters")
	}
	for _, change := range []bool{false, true} {
		name := "stable37"
		if change {
			name = "one-changed37"
		}
		b.Run(name, func(b *testing.B) {
			benchmarkNativeRevisionHintRows(b, endpoint, change)
		})
	}
}

func benchmarkNativeRevisionHintRows(b *testing.B, endpoint string, change bool) {
	b.Helper()
	b.StopTimer()
	const total, hot = 625, 37
	ctx, now := context.Background(), time.Unix(100, 0)
	transport := new(countedScanHTTP)
	kv, err := authoritykv.NewEtcd([]string{endpoint}, &http.Client{Transport: transport})
	if err != nil {
		b.Fatal(err)
	}
	fence, err := newFence()
	if err != nil {
		b.Fatal(err)
	}
	store, err := New(kv, "native-hinted-records-"+fence)
	if err != nil {
		b.Fatal(err)
	}
	member := mesh.Member{Node: "owner-0", Cell: "owner-0", Incarnation: "bench", Endpoint: "http://127.0.0.1"}
	bounds := foundation.Bounds{
		Min: foundation.Vec2{X: -16, Y: -16}, Max: foundation.Vec2{X: 16, Y: 16},
	}
	if _, err := store.EnsureTopology(ctx, bounds, []mesh.Assignment{{Node: member.Node, Cell: member.Cell, Bounds: bounds}}); err != nil {
		b.Fatal(err)
	}
	fixtureWorkRows(b, store, 1, hot, total-hot)
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		b.Fatal(err)
	}
	if err := store.Attach(ctx, member); err != nil {
		b.Fatal(err)
	}
	actor := memberIdentity(member)
	read := func() (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats) {
		work, proof, stats, err := index.ListForRevisionHintedFusedTick(ctx, actor, true)
		if err != nil || proof == nil || len(work.Records) != total {
			b.Fatalf("incomplete revision-hinted work sample: %+v %v", stats, err)
		}
		return work, proof, stats
	}
	sample, proof, _ := read()
	*transport = countedScanHTTP{}
	var decodeMerge time.Duration
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		before := *transport
		_, writer, err := proof.Topology(ctx, true)
		if err != nil || writer == nil {
			b.Fatalf("missing motion writer: %v", err)
		}
		committed, err := writer.Commit(ctx, sample.Records[:hot], now, time.Nanosecond)
		if err != nil || len(committed) != hot {
			b.Fatalf("could not seed %d acknowledgements: %v", hot, err)
		}
		expected := committed[0]
		wantVerified := hot
		if change {
			expected = commitNativeWorkSampleChange(b, ctx, store, actor, expected, entity.Move, foundation.Vec2{X: float64(i % 2)})
			wantVerified--
		}
		*transport = before
		b.StartTimer()
		var stats WorkTickSampleStats
		sample, proof, stats = read()
		b.StopTimer()
		decodeMerge += stats.DecodeMerge
		if stats.RevisionHintVerified != wantVerified || stats.RevisionHintFallback || !stats.FusionUsed ||
			transport.transactions-before.transactions != 1 || transport.ranges != before.ranges {
			b.Fatalf("unexpected motion hint path: %+v", stats)
		}
		assertNativeWorkSampleRecord(b, sample, expected)
		assertNativeWorkSampleRecord(b, sample, committed[hot-1])
	}
	b.ReportMetric(float64(decodeMerge.Nanoseconds())/float64(b.N), "decode_merge_ns/op")
	b.ReportMetric(float64(transport.requestBytes)/float64(b.N), "request_B/op")
	b.ReportMetric(float64(transport.bytes)/float64(b.N), "response_B/op")
}
