package authority

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

func BenchmarkNativeWorkMarkerChanges(b *testing.B) {
	endpoint := os.Getenv("DWE_BENCH_ETCD")
	if endpoint == "" {
		b.Skip("DWE_BENCH_ETCD points at an isolated etcd voter")
	}
	for _, replacement := range []bool{false, true} {
		workload := "stable-membership"
		if replacement {
			workload = "replace-one"
		}
		b.Run(workload, func(b *testing.B) {
			for _, incremental := range []bool{false, true} {
				mode := "full"
				if incremental {
					mode = "incremental"
				}
				b.Run(mode, func(b *testing.B) {
					benchmarkWorkMarkerChanges(b, endpoint, replacement, incremental)
				})
			}
		})
	}
}

func benchmarkWorkMarkerChanges(b *testing.B, endpoint string, replacement, incremental bool) {
	b.Helper()
	const hot, total = 64, 1250
	const node = foundation.NodeID("owner-0")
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
	store, err := New(kv, "work-delta-bench-"+suffix)
	if err != nil {
		b.Fatal(err)
	}
	fixtureWorkRows(b, store, 1, hot, total-hot)
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		b.Fatal(err)
	}
	if incremental {
		if err := index.EnablePrefixChanges(); err != nil {
			b.Fatal(err)
		}
	}
	initial, err := index.List(ctx, node, true)
	if err != nil || len(initial.Records) != total {
		b.Fatalf("populate cold membership, got=%d err=%v", len(initial.Records), err)
	}
	previousID := initial.Indexed[total-1]
	template := initial.Records[total-1]
	if !stableWorkRow(template, node) {
		b.Fatal("replacement template must be a cold record")
	}
	*transport = countedScanHTTP{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		oldID, activeID := previousID, previousID
		if replacement {
			b.StopTimer()
			counters := *transport
			activeID = foundation.EntityID(total + i + 1)
			row := template
			row.Authority.Entity, row.State.ID = activeID, activeID
			data, err := json.Marshal(row)
			if err != nil {
				b.Fatal(err)
			}
			writes := []authoritykv.Write{
				{Key: store.recordKey(oldID), Delete: true},
				{Key: store.workKey(node, oldID), Delete: true},
				{Key: store.recordKey(activeID), Data: data},
				{Key: store.workKey(node, activeID), Data: workIndexV1},
			}
			if ok, err := kv.Transact(ctx, nil, writes); !ok || err != nil {
				b.Fatal(ok, err)
			}
			previousID = activeID
			*transport = counters
			b.StartTimer()
		}
		got, err := index.List(ctx, node, true)
		if err != nil || len(got.Indexed) != total || got.Records[hot-1].State.Velocity.X != 1 ||
			got.Indexed[total-1] != activeID || got.Records[total-1].State.ID != activeID ||
			(replacement && slices.Contains(got.Indexed, oldID)) {
			b.Fatalf("snapshot does not prove current membership, count=%d replacement=%v chosen=%d old=%d: %v", len(got.Indexed), replacement, activeID, oldID, err)
		}
	}
	b.StopTimer()
	expectedRanges, expectedProved, expectedFallback := b.N, uint64(0), uint64(0)
	if incremental {
		if replacement {
			expectedRanges += b.N
			expectedFallback = uint64(b.N)
		} else {
			expectedProved = uint64(b.N)
		}
	}
	stats := index.MarkerDeltaStats()
	if transport.ranges != expectedRanges || transport.transactions != b.N ||
		stats.Proved != expectedProved || stats.Fallback != expectedFallback {
		b.Fatalf("read path mismatch ranges=%d exact=%d stats=%+v", transport.ranges, transport.transactions, stats)
	}
	b.ReportMetric(float64(transport.ranges)/float64(b.N), "range_http/op")
	b.ReportMetric(float64(transport.transactions)/float64(b.N), "exact_http/op")
	b.ReportMetric(float64(transport.requestBytes)/float64(b.N), "request_B/op")
	b.ReportMetric(float64(transport.bytes)/float64(b.N), "response_B/op")
}
