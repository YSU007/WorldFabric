package authority

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/internal/authoritykv"
)

// BenchmarkNativeCompactMotionPage isolates one fixed same-cell cohort from
// Worker scheduling, interest management and ownership transfer.
func BenchmarkNativeCompactMotionPage(b *testing.B) {
	configuration := os.Getenv("DWE_BENCH_MOTION_PAGE_ETCD")
	if configuration == "" {
		b.Skip("DWE_BENCH_MOTION_PAGE_ETCD must list three isolated etcd voter endpoints")
	}
	endpoints := strings.Split(configuration, ",")
	seen := make(map[string]bool, len(endpoints))
	for i, endpoint := range endpoints {
		endpoint = strings.TrimRight(strings.TrimSpace(endpoint), "/")
		if endpoint == "" || seen[endpoint] {
			b.Fatal("expected three distinct etcd voter endpoints")
		}
		seen[endpoint] = true
		endpoints[i] = endpoint
	}
	if len(endpoints) != 3 {
		b.Fatal("expected three distinct etcd voter endpoints")
	}
	for _, payload := range []int{32, 4096} {
		b.Run(fmt.Sprintf("private=%d", payload), func(b *testing.B) {
			b.Run("full", func(b *testing.B) { benchmarkCompactMotionPage(b, endpoints, payload, false) })
			b.Run("page", func(b *testing.B) { benchmarkCompactMotionPage(b, endpoints, payload, true) })
		})
	}
}

type compactMotionTraffic struct {
	requests       int
	sent, received int64
}

func (m *compactMotionTraffic) add(first, last countedScanHTTP) {
	m.requests += (last.ranges - first.ranges) + (last.transactions - first.transactions)
	m.sent += last.requestBytes - first.requestBytes
	m.received += last.bytes - first.bytes
}

func benchmarkCompactMotionPage(b *testing.B, endpoints []string, payload int, compact bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	transport := new(countedScanHTTP)
	backend, err := authoritykv.NewEtcd(endpoints, &http.Client{Transport: transport})
	if err != nil {
		b.Fatal(err)
	}
	f := newCompactMotionFixture(b, ctx, backend, motionFixtureWidth, payload)
	// Measure steady state: both branches have committed once, including
	// the existing compact page that must be read on the next step.
	initial, err := f.read(ctx, compact)
	if err != nil {
		b.Fatal(err)
	}
	warmed, err := f.advance(ctx, initial, compact)
	if err != nil {
		b.Fatal(err)
	}
	f.verify(b, warmed, 1)
	putsBefore, valueBytesBefore := f.kv.puts, f.kv.valueBytes
	var reads, writes compactMotionTraffic
	b.ReportAllocs()
	b.ResetTimer()
	for step := 1; step <= b.N; step++ {
		before := *transport
		sample, err := f.read(ctx, compact)
		if err != nil {
			b.Fatal(err)
		}
		afterRead := *transport
		written, err := f.advance(ctx, sample, compact)
		afterWrite := *transport
		b.StopTimer()
		if err != nil {
			b.Fatal(err)
		}
		f.verify(b, sample.rows, step)
		f.verify(b, written, step+1)
		if compact && sample.frame != uint64(step) {
			b.Fatalf("persisted frame %d, expected %d", sample.frame, step)
		}
		reads.add(before, afterRead)
		writes.add(afterRead, afterWrite)
		b.StartTimer()
	}
	b.StopTimer()
	final, err := f.read(ctx, compact)
	if err != nil {
		b.Fatal(err)
	}
	f.verify(b, final.rows, b.N+1)
	wantPuts := motionFixtureWidth
	if compact {
		wantPuts = 1
	}
	puts := f.kv.puts - putsBefore
	if reads.requests != b.N || writes.requests != b.N || puts != wantPuts*b.N {
		b.Fatalf("per-step shape changed: read HTTP=%d write HTTP=%d puts=%d across %d steps",
			reads.requests, writes.requests, puts, b.N)
	}
	steps := float64(b.N)
	b.ReportMetric(float64(reads.requests+writes.requests)/steps, "kv_http/op")
	b.ReportMetric(float64(reads.requests)/steps, "read_http/op")
	b.ReportMetric(float64(writes.requests)/steps, "write_http/op")
	b.ReportMetric(float64(puts)/steps, "puts/op")
	b.ReportMetric(float64(f.kv.valueBytes-valueBytesBefore)/steps, "put_value_B/op")
	b.ReportMetric(float64(reads.sent)/steps, "read_request_B/op")
	b.ReportMetric(float64(reads.received)/steps, "read_response_B/op")
	b.ReportMetric(float64(writes.sent)/steps, "write_request_B/op")
	b.ReportMetric(float64(writes.received)/steps, "write_response_B/op")
}
