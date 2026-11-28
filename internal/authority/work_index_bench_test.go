package authority

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type countedScanHTTP struct {
	ranges, transactions int
	bytes, requestBytes  int64
}

func (t *countedScanHTTP) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.ContentLength > 0 {
		t.requestBytes += req.ContentLength
	}
	switch req.URL.Path {
	case "/v3/kv/range":
		t.ranges++
	case "/v3/kv/txn":
		t.transactions++
	}
	res, err := http.DefaultTransport.RoundTrip(req)
	if err == nil {
		res.Body = &countedScanBody{ReadCloser: res.Body, bytes: &t.bytes}
	}
	return res, err
}

type countedScanBody struct {
	io.ReadCloser
	bytes *int64
}

func (b *countedScanBody) Read(dst []byte) (int, error) {
	count, err := b.ReadCloser.Read(dst)
	*b.bytes += int64(count)
	return count, err
}

// BenchmarkWorkerScope measures reads for one fixed active owner. The cold
// entities all belong to that owner in the one-owner control and are spread
// over the other owners in the multi-owner runs.
func BenchmarkWorkerScope(b *testing.B) {
	endpoint := os.Getenv("DWE_BENCH_ETCD")
	if endpoint == "" {
		b.Skip("DWE_BENCH_ETCD points at an isolated etcd test process")
	}
	const hot, cold = 128, 4096
	for _, owners := range []int{1, 2, 4, 8} {
		b.Run(fmt.Sprintf("owners=%d", owners), func(b *testing.B) {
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
			s, err := New(kv, "worker-bench-"+suffix)
			if err != nil {
				b.Fatal(err)
			}
			fixtureWorkRows(b, s, owners, hot, cold)
			work, err := s.EnsureWorkIndex(ctx)
			if err != nil {
				b.Fatal(err)
			}
			exactStore := &Store{kv: exactWorkBenchmarkStore{kv}, prefix: s.prefix, placementWriteFence: s.placementWriteFence}
			exact := &WorkIndex{store: exactStore}
			warmLoader := func() ([]Record, error) {
				got, err := work.List(ctx, "owner-0", true)
				return got.Records, err
			}
			if _, err := warmLoader(); err != nil {
				b.Fatal(err)
			}
			loaders := []struct {
				name  string
				count int
				fn    func() ([]Record, error)
			}{
				{"full", hot + cold, func() ([]Record, error) { return s.ListTick(ctx) }},
				{"scoped-exact", hot, func() ([]Record, error) { got, err := exact.List(ctx, "owner-0", true); return got.Records, err }},
				{"scoped-warm", hot, warmLoader},
			}
			if owners == 1 {
				loaders[1].count = hot + cold
				loaders[2].count = hot + cold
			}
			for _, loader := range loaders {
				b.Run(loader.name, func(b *testing.B) {
					*transport = countedScanHTTP{}
					b.ReportAllocs()
					b.ResetTimer()
					for range b.N {
						rows, err := loader.fn()
						if err != nil || len(rows) != loader.count {
							b.Fatalf("rows=%d want=%d error=%v", len(rows), loader.count, err)
						}
					}
					b.StopTimer()
					b.ReportMetric(float64(transport.ranges)/float64(b.N), "range_http/op")
					b.ReportMetric(float64(transport.transactions)/float64(b.N), "exact_http/op")
					b.ReportMetric(float64(transport.bytes)/float64(b.N), "response_B/op")
					b.ReportMetric(float64(loader.count), "rows/op")
				})
			}
		})
	}
}

// Hide optional changed reads so both benchmark branches share the index,
// transport, stored payload, and fixed exact-row transaction size.
type exactWorkBenchmarkStore struct {
	authoritykv.ScopedStore
}

func BenchmarkWorkerScopeChurn(b *testing.B) {
	endpoint := os.Getenv("DWE_BENCH_ETCD")
	if endpoint == "" {
		b.Skip("DWE_BENCH_ETCD points at an isolated etcd test process")
	}
	const hot, cold = 128, 4096
	for _, mode := range []string{"scoped-exact", "scoped-warm", "revisioned"} {
		b.Run(mode, func(b *testing.B) {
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
			s, err := New(kv, "worker-churn-"+suffix)
			if err != nil {
				b.Fatal(err)
			}
			fixtureWorkRows(b, s, 1, hot, cold)
			if mode == "scoped-exact" {
				s.kv = exactWorkBenchmarkStore{kv}
			}
			open := s.EnsureWorkIndex
			if mode == "revisioned" {
				open = s.EnsureRevisionedWorkIndex
			}
			work, err := open(ctx)
			if err != nil {
				b.Fatal(err)
			}
			first, err := work.List(ctx, "owner-0", true)
			if err != nil {
				b.Fatal(err)
			}
			*transport = countedScanHTTP{}
			b.ReportAllocs()
			b.ResetTimer()
			for step := range b.N {
				b.StopTimer()
				counters := *transport
				advanceWorkFixture(b, s, first.Records[:hot], step)
				*transport = counters
				b.StartTimer()
				got, err := work.List(ctx, "owner-0", true)
				if err != nil || len(got.Records) != hot+cold || got.Records[hot-1].State.Position.X != float64(step+1) {
					b.Fatalf("scan rows=%d, failed to observe mover step %d: %v", len(got.Records), step+1, err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(transport.ranges)/float64(b.N), "range_http/op")
			b.ReportMetric(float64(transport.transactions)/float64(b.N), "exact_http/op")
			b.ReportMetric(float64(transport.bytes)/float64(b.N), "response_B/op")
			b.ReportMetric(float64(hot+cold), "rows/op")
		})
	}
}

func advanceWorkFixture(b *testing.B, s *Store, hot []Record, step int) {
	b.Helper()
	for chunk := range slices.Chunk(hot, 64) {
		writes := make([]authoritykv.Write, 0, len(chunk))
		for _, row := range chunk {
			row.State.Position.X = float64(step + 1)
			row.State.Version += foundation.Version(step + 1)
			row.State.ViewVersion = row.State.Version
			data, err := json.Marshal(row)
			if err != nil {
				b.Fatal(err)
			}
			writes = append(writes, authoritykv.Write{Key: s.recordKey(row.Authority.Entity), Data: data})
		}
		if done, err := s.kv.Transact(context.Background(), nil, writes); err != nil || !done {
			b.Fatal(done, err)
		}
	}
}

func fixtureWorkRows(b *testing.B, s *Store, owners, hot, cold int) {
	b.Helper()
	ctx := context.Background()
	components := map[string]entity.Component{
		"public":  {Public: true, Data: []byte(strings.Repeat("p", 128))},
		"private": {Data: []byte(strings.Repeat("v", 1024))},
	}
	writes := make([]authoritykv.Write, 0, 64)
	for ordinal := range hot + cold {
		id := foundation.EntityID(ordinal + 1)
		owner := 0
		var velocity foundation.Vec2
		if ordinal < hot {
			velocity.X = 1
		} else if owners > 1 {
			owner = 1 + (ordinal-hot)%(owners-1)
		}
		name := fmt.Sprintf("owner-%d", owner)
		member := mesh.Member{Node: foundation.NodeID(name), Cell: foundation.CellID(name), Incarnation: "bench", Endpoint: "http://127.0.0.1"}
		state := entity.Snapshot{ID: id, Version: 1, ViewVersion: 1, Spec: entity.Spec{Kind: "fixture", Velocity: velocity, Components: components}}
		row := Record{Authority: assign(id, 1, member), Fencing: "work-benchmark", State: state}
		data, err := json.Marshal(row)
		if err != nil {
			b.Fatal(err)
		}
		writes = append(writes, authoritykv.Write{Key: s.recordKey(id), Data: data})
		if len(writes) == cap(writes) || ordinal+1 == hot+cold {
			if ok, err := s.kv.Transact(ctx, nil, writes); !ok || err != nil {
				b.Fatal(ok, err)
			}
			writes = writes[:0]
		}
	}
}
