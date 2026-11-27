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

// BenchmarkNativeFusedWorkTick measures bounded WorkIndex samples on real etcd.
// Each arm warms its own cache. Fenced mutations occur between timed reads.
func BenchmarkNativeFusedWorkTick(b *testing.B) {
	endpoint := os.Getenv("DWE_BENCH_ETCD")
	if endpoint == "" {
		b.Skip("DWE_BENCH_ETCD points at an isolated etcd test process")
	}
	for _, test := range []struct {
		name  string
		hot   int
		churn bool
	}{
		{name: "stable64", hot: 64},
		{name: "changed-hot-set64", hot: 64, churn: true},
		{name: "over-cap94", hot: 94},
	} {
		b.Run(test.name, func(b *testing.B) {
			for _, mode := range []string{"default", "fused", "marker-delta"} {
				b.Run(mode, func(b *testing.B) {
					benchmarkNativeFusedSample(b, endpoint, test.hot, test.churn, mode)
				})
			}
		})
	}
}

func benchmarkNativeFusedSample(b *testing.B, endpoint string, hotCount int, churn bool, mode string) {
	b.Helper()
	b.StopTimer()
	const total = 1250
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
	store, err := New(kv, "native-fused-work-"+suffix)
	if err != nil {
		b.Fatal(err)
	}
	member := mesh.Member{Node: "owner-0", Cell: "owner-0", Incarnation: "bench", Endpoint: "http://127.0.0.1"}
	bounds := foundation.Bounds{
		Min: foundation.Vec2{X: -16, Y: -16}, Max: foundation.Vec2{X: 16, Y: 16},
	}
	// Establish genesis topology while the world is empty. Retrofit the
	// index from fixture rows before allowing an authority writer to attach.
	if _, err := store.EnsureTopology(ctx, bounds, []mesh.Assignment{{Node: member.Node, Cell: member.Cell, Bounds: bounds}}); err != nil {
		b.Fatal(err)
	}
	fixtureWorkRows(b, store, 1, hotCount, total-hotCount)
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		b.Fatal(err)
	}
	if err := store.Attach(ctx, member); err != nil {
		b.Fatal(err)
	}
	actor := memberIdentity(member)
	read := index.ListForTick
	switch mode {
	case "fused":
		read = index.ListForFusedTick
	case "marker-delta":
		read = index.ListForFusedMarkerDeltaTick
	}
	warm, proof, _, err := read(ctx, actor, true)
	if err != nil || proof == nil || len(warm.Records) != total {
		b.Fatalf("failed to warm complete work sample: rows=%d, proof=%t, err=%v", len(warm.Records), proof != nil, err)
	}
	hot, cold := warm.Records[hotCount-1], warm.Records[hotCount]
	*transport = countedScanHTTP{}

	wantRange, wantTxn := 1, 1
	wantAttempt := mode != "default" && hotCount <= maxFusedWorkHot
	wantDelta := mode == "marker-delta" && wantAttempt
	wantDeltaRows := 0
	if wantDelta && churn {
		wantDeltaRows = 2
	}
	wantUsed, wantMiss := wantAttempt && !churn, wantAttempt && churn
	if wantAttempt {
		wantRange = 0
		if wantMiss {
			wantTxn++
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for step := range b.N {
		before := *transport
		if churn {
			parked := commitNativeWorkSampleChange(b, ctx, store, actor, hot, entity.SetVelocity, foundation.Vec2{})
			hot = commitNativeWorkSampleChange(b, ctx, store, actor, cold, entity.SetVelocity, foundation.Vec2{X: 1})
			cold = parked
		} else {
			hot = commitNativeWorkSampleChange(b, ctx, store, actor, hot, entity.Move, foundation.Vec2{X: float64(1 + step%2)})
		}
		// Keep writes and their validation outside the reported sampling cost.
		*transport = before
		b.StartTimer()
		sample, proof, stats, err := read(ctx, actor, true)
		b.StopTimer()
		if err != nil || proof == nil || len(sample.Indexed) != total || len(sample.Records) != total {
			b.Fatalf("incomplete work sample: indexed=%d, rows=%d, proof=%t, err=%v",
				len(sample.Indexed), len(sample.Records), proof != nil, err)
		}
		if stats.FusionAttempted != wantAttempt || stats.FusionUsed != wantUsed ||
			stats.FusionMiss != wantMiss || stats.FusionLimited {
			b.Fatalf("incorrect fusion outcome for sample %d: %+v", step, stats)
		}
		if stats.DeltaAttempted != wantDelta || stats.DeltaProved != wantDelta ||
			stats.DeltaFallback || stats.DeltaRows != wantDeltaRows {
			b.Fatalf("incorrect delta proof outcome for sample %d: %+v", step, stats)
		}
		top, writer, err := proof.Topology(ctx, true)
		if err != nil || writer == nil || top.Revision <= 0 || top.Revision > sample.Revision ||
			writer.TopologyRevision() != top.Revision {
			b.Fatalf("sample %d lacks current topology and member proof: %+v, %v", step, top, err)
		}
		if sample.Revision < hot.Revision {
			b.Fatalf("sample %d is at revision %d before the canonical write at %d", step, sample.Revision, hot.Revision)
		}
		assertNativeWorkSampleRecord(b, sample, hot)
		if churn {
			assertNativeWorkSampleRecord(b, sample, cold)
		}
		if ranges, txns := transport.ranges-before.ranges, transport.transactions-before.transactions; ranges != wantRange || txns != wantTxn {
			b.Fatalf("sample %d used %d range and %d transaction requests, want %d and %d",
				step, ranges, txns, wantRange, wantTxn)
		}
	}
	b.ReportMetric(float64(transport.ranges)/float64(b.N), "range_http/op")
	b.ReportMetric(float64(transport.transactions)/float64(b.N), "txn_http/op")
	b.ReportMetric(float64(transport.requestBytes)/float64(b.N), "request_B/op")
	b.ReportMetric(float64(transport.bytes)/float64(b.N), "response_B/op")
	b.ReportMetric(total, "rows/op")
}

func commitNativeWorkSampleChange(b *testing.B, ctx context.Context, store *Store, actor mesh.Identity,
	current Record, kind entity.CommandKind, vector foundation.Vec2,
) Record {
	b.Helper()
	state := current.State
	if err := state.ApplyKinematics(entity.Command{Target: state.ID, Kind: kind, Vector: vector}); err != nil {
		b.Fatal(err)
	}
	next, err := store.Commit(ctx, actor, current, Update{State: state, Timers: current.Timers})
	if err != nil || next.Revision <= current.Revision || next.State.Version <= current.State.Version {
		b.Fatalf("fixture change was not committed: entity=%d, previous revision=%d, next revision=%d, err=%v",
			state.ID, current.Revision, next.Revision, err)
	}
	return next
}

func assertNativeWorkSampleRecord(b *testing.B, sample WorkSnapshot, expected Record) {
	b.Helper()
	current := sample.Records[int(expected.State.ID)-1]
	if current.Authority != expected.Authority || current.Fencing != expected.Fencing || current.Revision != expected.Revision ||
		current.State.Version != expected.State.Version || current.State.Position != expected.State.Position ||
		current.State.Velocity != expected.State.Velocity {
		b.Fatalf("stale sample record for entity %d: observed revision %d, committed revision %d",
			expected.State.ID, current.Revision, expected.Revision)
	}
}
