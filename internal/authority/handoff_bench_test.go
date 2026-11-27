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

func BenchmarkNativeFencedHandoff(b *testing.B) {
	benchmarkNativeHandoff(b, false)
}

func BenchmarkNativeObservedHandoff(b *testing.B) {
	benchmarkNativeHandoff(b, true)
}

func benchmarkNativeHandoff(b *testing.B, observed bool) {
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
	store, err := New(kv, "native-handoff-"+suffix)
	if err != nil {
		b.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	members := [2]mesh.Member{
		{Node: "one", Cell: "west", Incarnation: "native-west", Endpoint: "http://127.0.0.1:10001"},
		{Node: "two", Cell: "east", Incarnation: "native-east", Endpoint: "http://127.0.0.1:10002"},
	}
	for _, member := range members {
		lease, err := kv.GrantLease(ctx, 300)
		if err != nil {
			b.Fatal(err)
		}
		if err := store.AttachLeased(ctx, member, lease.ID); err != nil {
			b.Fatal(err)
		}
	}
	if _, err := store.EnsureTopology(ctx, topologyBounds, topologyAssignments(10, members[0].Node)); err != nil {
		b.Fatal(err)
	}
	current, err := store.Create(ctx, memberIdentity(members[0]), entity.Spec{
		Kind: "subject", Position: foundation.Vec2{X: 2},
		Components: map[string]entity.Component{"name": {Data: []byte("benchmark owner transfer"), Public: true}},
	})
	if err != nil {
		b.Fatal(err)
	}
	id := current.Authority.Entity
	pending := Timer{ID: "preserved-timer", At: time.Now().UTC().Add(time.Hour), Command: entity.Command{
		Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: 4},
	}}
	current, err = store.Commit(ctx, memberIdentity(members[0]), current, Update{State: current.State, Timers: []Timer{pending}})
	if err != nil {
		b.Fatal(err)
	}
	*transport = countedScanHTTP{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		src, dest := members[i%2], members[(i+1)%2]
		intentID := strconv.Itoa(i)
		state := moving(current.State, float64(2+10*((i+1)%2)))
		key := commandKey(intentID, "move")
		effect := entity.Command{Target: id, Kind: entity.Move, Vector: state.Position}
		current, err = store.Begin(ctx, memberIdentity(src), current, Migration{
			ID: intentID, Target: memberIdentity(dest), TargetCell: dest.Cell, GeometryVersion: 1,
			Destination: state, Key: &key, Effect: &effect,
		})
		if err != nil {
			b.Fatal(err)
		}
		for _, step := range [...]Stage{Frozen, Transferring, TargetReady, Committing, Committed, Forwarding} {
			actor := src
			if step == TargetReady || step == Forwarding {
				actor = dest
			}
			if observed {
				current, err = store.AdvanceFrom(ctx, memberIdentity(actor), current, step)
			} else {
				current, err = store.Advance(ctx, memberIdentity(actor), id, intentID, step)
			}
			if err != nil {
				b.Fatal(err)
			}
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(transport.ranges+transport.transactions)/float64(b.N), "http/op")
	b.ReportMetric(float64(transport.ranges)/float64(b.N), "range_http/op")
	b.ReportMetric(float64(transport.transactions)/float64(b.N), "txn_http/op")
	if current.Authority.Epoch != foundation.Epoch(b.N)+1 || current.Migration.Stage != Forwarding ||
		len(current.Timers) != 1 || !equalTimer(current.Timers[0], pending) {
		b.Fatalf("unexpected final authority: %+v", current)
	}
}
