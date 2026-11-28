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

// BenchmarkNativeTimerWorkCache measures a stable event inventory on etcd.
// The candidate set and the actively persisted timers are identical in both arms.
func BenchmarkNativeTimerWorkCache(b *testing.B) {
	endpoint := os.Getenv("DWE_BENCH_ETCD")
	if endpoint == "" {
		b.Skip("DWE_BENCH_ETCD points at an isolated etcd test process")
	}
	b.Run("uncached", func(b *testing.B) { benchmarkTimerWorkCache(b, endpoint, false) })
	b.Run("cached", func(b *testing.B) { benchmarkTimerWorkCache(b, endpoint, true) })
}

func benchmarkTimerWorkCache(b *testing.B, endpoint string, cached bool) {
	b.Helper()
	b.StopTimer()
	const total, timers = 1250, 250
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
	s, err := New(kv, "native-timer-work-"+suffix)
	if err != nil {
		b.Fatal(err)
	}
	member := mesh.Member{Node: "owner-0", Cell: "owner-0", Incarnation: "bench", Endpoint: "http://127.0.0.1"}
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -16, Y: -16}, Max: foundation.Vec2{X: 16, Y: 16}}
	if _, err := s.EnsureTopology(ctx, bounds, []mesh.Assignment{{Node: member.Node, Cell: member.Cell, Bounds: bounds}}); err != nil {
		b.Fatal(err)
	}
	fixtureWorkRows(b, s, 1, 0, total)
	var index *WorkIndex
	if cached {
		index, err = s.EnsureEventTimerWorkIndex(ctx, 0)
		if err == nil {
			err = s.AttachWithEventTimerWorkIndex(ctx, member, 0)
		}
	} else {
		index, err = s.EnsureRevisionedWorkIndex(ctx)
		if err == nil {
			err = s.Attach(ctx, member)
		}
	}
	if err != nil {
		b.Fatal(err)
	}
	actor := memberIdentity(member)
	for i := range timers {
		id := foundation.EntityID(total - i)
		row, err := s.Get(ctx, id)
		if err != nil {
			b.Fatal(err)
		}
		timer := Timer{ID: "arrival", At: time.Unix(4102444800, 0).UTC(), Command: entity.Command{
			Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: 1},
		}}
		if _, err := s.Commit(ctx, actor, row, Update{State: row.State, Timers: []Timer{timer}}); err != nil {
			b.Fatal(err)
		}
	}
	warm, proof, _, err := index.ListForMarkerDeltaEventTick(ctx, actor)
	if err != nil || proof == nil || len(warm.Records) != total {
		b.Fatalf("failed to warm complete inventory: rows=%d, proof=%t, err=%v", len(warm.Records), proof != nil, err)
	}
	// The final canonical transaction also refreshes both controls.
	wantExact, wantReused := timers+2, 0
	if cached {
		wantExact, wantReused = 0, timers
	}
	*transport = countedScanHTTP{}
	var exact, reused int
	b.ReportAllocs()
	b.ResetTimer()
	b.StartTimer()
	for range b.N {
		sample, proof, stats, err := index.ListForMarkerDeltaEventTick(ctx, actor)
		if err != nil || proof == nil || len(sample.Records) != total || stats.MarkerDeltaProofs != 1 ||
			stats.CanonicalRequestedKeys != wantExact || stats.TimerRowsReused != wantReused {
			b.Fatalf("invalid inventory or timer evidence: rows=%d, proof=%t, stats=%+v, err=%v",
				len(sample.Records), proof != nil, stats, err)
		}
		exact += stats.CanonicalRequestedKeys
		reused += stats.TimerRowsReused
	}
	b.StopTimer()
	b.ReportMetric(float64(exact)/float64(b.N), "canonical_keys_with_controls/op")
	b.ReportMetric(float64(reused)/float64(b.N), "timer_reuses/op")
	b.ReportMetric(float64(transport.transactions)/float64(b.N), "txn/op")
	b.ReportMetric(float64(transport.bytes)/float64(b.N), "response_B/op")
}
