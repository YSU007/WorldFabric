package authority

import (
	"context"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func BenchmarkNativeCommandCommit(b *testing.B) {
	endpoint := os.Getenv("DWE_BENCH_ETCD")
	if endpoint == "" {
		b.Skip("DWE_BENCH_ETCD points at an isolated etcd test process")
	}
	transport := new(countedScanHTTP)
	kv, err := authoritykv.NewEtcd([]string{endpoint}, &http.Client{Transport: transport})
	if err != nil {
		b.Fatal(err)
	}
	suffix, err := newFence()
	if err != nil {
		b.Fatal(err)
	}
	store, err := New(kv, "native-command-"+suffix)
	if err != nil {
		b.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	member := mesh.Member{Node: "one", Cell: "west", Incarnation: "bench", Endpoint: "http://127.0.0.1:10001"}
	if err := store.Attach(ctx, member); err != nil {
		b.Fatal(err)
	}
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -10, Y: -10}, Max: foundation.Vec2{X: 10, Y: 10}}
	assignments := []mesh.Assignment{{Node: member.Node, Cell: member.Cell, Bounds: bounds}}
	if _, err := store.EnsureTopology(ctx, bounds, assignments); err != nil {
		b.Fatal(err)
	}
	identity := memberIdentity(member)
	current, err := store.Create(ctx, identity, entity.Spec{Kind: "mover"})
	if err != nil {
		b.Fatal(err)
	}
	id := current.Authority.Entity
	*transport = countedScanHTTP{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		command := entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 1 - float64(2*(i%2))}}
		key := commandKey(strconv.Itoa(i), "velocity intent")
		var changed *entity.Record
		changed, err = entity.Restore(current.State)
		if err != nil {
			b.Fatal(err)
		}
		if err := changed.Apply(command); err != nil {
			b.Fatal(err)
		}
		current, err = store.Commit(ctx, identity, current, Update{State: changed.Snapshot(), Key: &key, Effect: &command})
		if err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(transport.ranges+transport.transactions)/float64(b.N), "http/op")
	b.ReportMetric(float64(transport.ranges)/float64(b.N), "range_http/op")
	b.ReportMetric(float64(transport.transactions)/float64(b.N), "txn_http/op")
	last := commandKey(strconv.Itoa(b.N-1), "velocity intent")
	if hit, err := store.LookupReceipt(ctx, id, last); err != nil || !hit || current.State.Version != foundation.Version(b.N)+1 {
		b.Fatalf("final version %d hit %t error %v", current.State.Version, hit, err)
	}
}
