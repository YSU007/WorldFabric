package authority

import (
	"bytes"
	"context"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authoritykv"
)

// BenchmarkNativeChunkRead measures a single serial Chunk read at the Store
// boundary. Both arms use the same materialized Chunk and warm HTTP client.
// Run with -benchtime=128x for equal fixed-size latency samples per arm.
func BenchmarkNativeChunkRead(b *testing.B) {
	endpoint := os.Getenv("DWE_BENCH_ETCD")
	if endpoint == "" {
		b.Skip("DWE_BENCH_ETCD points at an isolated etcd test process")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	transport := new(countedScanHTTP)
	backend, err := authoritykv.NewEtcd([]string{endpoint}, &http.Client{Transport: transport})
	if err != nil {
		b.Fatal(err)
	}
	suffix, err := newFence()
	if err != nil {
		b.Fatal(err)
	}
	config := chunkConfig()
	config.World = foundation.WorldID("chunk-read-benchmark-" + suffix)
	store, err := New(backend, Namespace(config.World, config.Space))
	if err != nil {
		b.Fatal(err)
	}
	id := makeChunkID(config, 0, 0)
	payload := make([]byte, 128<<10)
	random := rand.New(rand.NewPCG(23, 53))
	for i := range payload {
		payload[i] = byte(random.Uint32())
	}
	version, err := store.WriteChunk(ctx, config, id, 0, payload)
	if err != nil || version != 1 {
		b.Fatalf("unchanged benchmark fixture version=%d err=%v", version, err)
	}
	matches := func(c world.Chunk) bool {
		return c.ID == id && c.Version == version && bytes.Equal(c.Data, payload)
	}
	full, found, err := store.ReadChunk(ctx, config, id)
	if err != nil || !found || !matches(full) {
		b.Fatalf("full read could not verify the seeded chunk: found=%t err=%v", found, err)
	}
	warm, err := store.ReadChunkWithProof(ctx, config, id, ChunkReadProof{})
	if err != nil || !warm.Found || warm.Unchanged || !warm.Proof.Valid() || !matches(warm.Chunk) {
		b.Fatalf("proof could not verify the seeded chunk: found=%t unchanged=%t err=%v", warm.Found, warm.Unchanged, err)
	}
	for _, test := range []struct {
		name               string
		warm               bool
		ranges, exactReads int
	}{
		{name: "full-128KiB", ranges: 2},
		{name: "warm-proof-128KiB", warm: true, exactReads: 1},
	} {
		b.Run(test.name, func(b *testing.B) {
			*transport = countedScanHTTP{}
			times := make([]int64, min(b.N, 512))
			var last world.Chunk
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				var start time.Time
				if i < len(times) {
					start = time.Now()
				}
				if test.warm {
					rec, err := store.ReadChunkWithProof(ctx, config, id, warm.Proof)
					if err != nil || !rec.Found || !rec.Unchanged || !rec.Proof.Valid() ||
						rec.Chunk.ID != (world.ChunkID{}) || rec.Chunk.Version != 0 || rec.Chunk.Data != nil {
						b.Fatalf("unproved cache reuse: found=%t unchanged=%t err=%v", rec.Found, rec.Unchanged, err)
					}
				} else {
					chunk, found, err := store.ReadChunk(ctx, config, id)
					if err != nil || !found || chunk.ID != id || chunk.Version != version || len(chunk.Data) != len(payload) {
						b.Fatalf("wrong full read: found=%t size=%d version=%d err=%v", found, len(chunk.Data), chunk.Version, err)
					}
					last = chunk
				}
				if i < len(times) {
					times[i] = time.Since(start).Nanoseconds()
				}
			}
			b.StopTimer()
			if !test.warm && !matches(last) {
				b.Fatal("full-read bytes diverged from the warmed chunk")
			}
			if transport.ranges != test.ranges*b.N || transport.transactions != test.exactReads*b.N {
				b.Fatalf("unexpected request counts: range=%d transaction=%d", transport.ranges, transport.transactions)
			}
			b.ReportMetric(float64(transport.ranges)/float64(b.N), "range_http/op")
			b.ReportMetric(float64(transport.transactions)/float64(b.N), "exact_http/op")
			b.ReportMetric(float64(transport.requestBytes)/float64(b.N), "request_B/op")
			b.ReportMetric(float64(transport.bytes)/float64(b.N), "response_B/op")
			reportNativeChunkReadLatency(b, times)
		})
	}
	// A cache entry that helped the measured reads must miss after a write.
	payload[0] ^= 255
	next, err := store.WriteChunk(ctx, config, id, version, payload)
	if err != nil || next != version+1 {
		b.Fatalf("replace benchmark fixture version=%d err=%v", next, err)
	}
	version = next
	current, err := store.ReadChunkWithProof(ctx, config, id, warm.Proof)
	if err != nil || current.Unchanged || !current.Found || !current.Proof.Valid() || !matches(current.Chunk) {
		b.Fatalf("updated chunk did not refresh an old proof: found=%t unchanged=%t err=%v", current.Found, current.Unchanged, err)
	}
}

func reportNativeChunkReadLatency(b *testing.B, times []int64) {
	slices.Sort(times)
	for _, metric := range []struct {
		name       string
		percentile int
	}{
		{"p50-ns/op", 50},
		{"p95-ns/op", 95},
		{"p99-ns/op", 99},
	} {
		index := (len(times)*metric.percentile+99)/100 - 1
		b.ReportMetric(float64(times[index]), metric.name)
	}
}
