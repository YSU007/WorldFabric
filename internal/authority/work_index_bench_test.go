package authority

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type countedScanHTTP struct {
	ranges, transactions int
	bytes                int64
}

func (t *countedScanHTTP) RoundTrip(req *http.Request) (*http.Response, error) {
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
			loaders := []struct {
				name  string
				count int
				fn    func() ([]Record, error)
			}{
				{"full", hot + cold, func() ([]Record, error) { return s.ListTick(ctx) }},
				{"scoped", hot, func() ([]Record, error) { got, err := work.List(ctx, "owner-0", true); return got.Records, err }},
			}
			if owners == 1 {
				loaders[1].count = hot + cold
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
