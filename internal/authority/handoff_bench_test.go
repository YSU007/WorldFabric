package authority

import (
	"bytes"
	"context"
	"encoding/json"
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

func nativeHandoffStore(ctx context.Context, b *testing.B) (*Store, *countedScanHTTP, [2]mesh.Member) {
	b.Helper()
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
	return store, transport, members
}

func benchmarkNativeHandoff(b *testing.B, observed bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	store, transport, members := nativeHandoffStore(ctx, b)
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

// BenchmarkNativeMotionHandoffGroup measures a cohort of independent, receipt-free
// motion handoffs against an isolated native etcd process.
func BenchmarkNativeMotionHandoffGroup(b *testing.B) {
	for _, run := range []struct {
		name    string
		grouped bool
	}{
		{name: "scalar", grouped: false},
		{name: "batch", grouped: true},
	} {
		b.Run(run.name, func(b *testing.B) { benchmarkNativeMotionHandoffGroup(b, run.grouped) })
	}
}

func benchmarkNativeMotionHandoffGroup(b *testing.B, grouped bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	store, transport, members := nativeHandoffStore(ctx, b)
	if _, err := store.EnsureWorkIndex(ctx); err != nil {
		b.Fatal(err)
	}
	const width = MaxHandoffBatch
	current := make([]Record, width)
	for i := range current {
		record, err := store.Create(ctx, memberIdentity(members[0]), entity.Spec{
			Kind: "subject", Position: foundation.Vec2{X: 2}, Velocity: foundation.Vec2{X: 10},
		})
		if err != nil {
			b.Fatal(err)
		}
		current[i] = record
	}
	starts := make([]HandoffBatchStart, width)
	refs := make([]HandoffRef, width)
	*transport = countedScanHTTP{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		src, dest := members[i%2], members[(i+1)%2]
		source, target := memberIdentity(src), memberIdentity(dest)
		intentID := strconv.Itoa(i)
		for j, row := range current {
			state := moving(row.State, float64(2+10*((i+1)%2)))
			starts[j] = HandoffBatchStart{Expected: row, Request: Migration{
				ID: intentID, Target: target, TargetCell: dest.Cell, GeometryVersion: 1, Destination: state,
			}}
			refs[j] = HandoffRef{Entity: row.Authority.Entity, ID: intentID}
		}
		if grouped {
			rows, err := store.BeginBatch(ctx, source, starts)
			if err != nil {
				b.Fatal(err)
			}
			current = rows
		} else {
			for j, start := range starts {
				observed, err := store.Begin(ctx, source, start.Expected, start.Request)
				if err != nil {
					b.Fatal(err)
				}
				current[j] = observed
			}
		}
		for _, stage := range [...]Stage{Frozen, Transferring, TargetReady, Committing, Committed, Forwarding} {
			actor := source
			if stage == TargetReady || stage == Forwarding {
				actor = target
			}
			if grouped {
				rows, err := store.AdvanceBatch(ctx, actor, source, target, refs, stage)
				if err != nil {
					b.Fatal(err)
				}
				current = rows
			} else {
				for j, row := range current {
					observed, err := store.AdvanceFrom(ctx, actor, row, stage)
					if err != nil {
						b.Fatal(err)
					}
					current[j] = observed
				}
			}
		}
	}
	b.StopTimer()
	total := float64(b.N) * width
	b.ReportMetric(float64(transport.ranges+transport.transactions)/total, "http/entity")
	b.ReportMetric(float64(transport.bytes)/total, "response_B/entity")
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/total, "ns/entity")
	for _, row := range current {
		if row.Authority.Epoch != foundation.Epoch(b.N)+1 || row.Migration.Stage != Forwarding {
			b.Fatalf("unexpected final authority: %+v", row)
		}
	}
}

// BenchmarkNativeTickHandoffPrepare isolates the source prepare from both
// tick sampling and peer phases. Each operation uses the same entity payload
// with a fresh migration ID. The read and write counters cover only Prepare.
func BenchmarkNativeTickHandoffPrepare(b *testing.B) {
	benchmarkNativeTickHandoffReadModes(b, 4<<10, false)
}

func BenchmarkNativeTickHandoffPrepareHotStale(b *testing.B) {
	benchmarkNativeTickHandoffReadModes(b, 4<<10, true)
}

func BenchmarkNativeTickHandoffPrepareSmall(b *testing.B) {
	benchmarkNativeTickHandoffReadModes(b, 8, false)
}

func BenchmarkNativeTickHandoffPrepareSmallHotStale(b *testing.B) {
	benchmarkNativeTickHandoffReadModes(b, 8, true)
}

func benchmarkNativeTickHandoffReadModes(b *testing.B, componentBytes int, hotStale bool) {
	for _, sample := range []bool{false, true} {
		name := "full-read"
		if sample {
			name = "tick-sample"
		}
		b.Run(name, func(b *testing.B) { benchmarkNativeTickHandoffPrepare(b, componentBytes, sample, hotStale) })
	}
}

func benchmarkNativeTickHandoffPrepare(b *testing.B, componentBytes int, sample, hotStale bool) {
	b.StopTimer()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	store, transport, members := nativeHandoffStore(ctx, b)
	source, target := memberIdentity(members[0]), members[1]
	const width = MaxHandoffBatch
	request := TickHandoffBatch{
		TargetNode: target.Node, TargetCell: target.Cell, GeometryVersion: 1,
		Cutoff: time.Unix(10_000, 0).UTC(), Step: time.Second,
		Moves: make([]HandoffRef, width),
	}
	// Rewrite the isolated fixture between iterations to restore exactly
	// the same source record, without timing reverse handoffs or adding
	// previous migration snapshots to the read payload.
	reset := make([]authoritykv.Write, width)
	private := bytes.Repeat([]byte{0xa5}, componentBytes)
	for i := range request.Moves {
		row, err := store.Create(ctx, source, entity.Spec{
			Kind: "subject", Position: foundation.Vec2{X: 2}, Velocity: foundation.Vec2{X: 10},
			Components: map[string]entity.Component{"private": {Data: private}},
		})
		if err != nil {
			b.Fatal(err)
		}
		id := row.Authority.Entity
		request.Moves[i].Entity = id
		timer := Timer{ID: "future", At: request.Cutoff.Add(time.Minute), Command: entity.Command{
			Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: 4},
		}}
		row, err = store.Commit(ctx, source, row, Update{State: row.State, Timers: []Timer{timer}})
		if err != nil {
			b.Fatal(err)
		}
		data, err := json.Marshal(row)
		if err != nil {
			b.Fatal(err)
		}
		reset[i] = authoritykv.Write{Key: store.recordKey(id), Data: data}
	}
	var total countedScanHTTP
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		if i > 0 {
			ok, err := store.kv.Transact(ctx, nil, reset)
			if err != nil || !ok {
				b.Fatalf("reset source fixture: %t, %v", ok, err)
			}
		}
		records, _, err := store.ListTickRevision(ctx, true)
		if err != nil || len(records) != width {
			b.Fatalf("sample source fixture: %d records, %v", len(records), err)
		}
		intent := "prepare-" + strconv.Itoa(i)
		for j := range request.Moves {
			request.Moves[j].ID = intent
			if hotStale && j%4 == 0 {
				record := records[j]
				if _, err := store.Commit(ctx, source, record, Update{
					State: moving(record.State, 3), Timers: record.Timers,
				}); err != nil {
					b.Fatalf("advance a hot source sample: %v", err)
				}
			}
		}
		*transport = countedScanHTTP{}
		var prepared TickHandoffPreparation
		b.StartTimer()
		if sample {
			prepared, err = store.BeginTickHandoffBatchFromSample(ctx, source, request, records)
		} else {
			prepared, err = store.BeginTickHandoffBatch(ctx, source, request)
		}
		b.StopTimer()
		if err != nil || len(prepared.Included) != width || prepared.Target != target {
			b.Fatalf("prepare only: %d records, %v", len(prepared.Included), err)
		}
		if transport.ranges != 0 || transport.transactions != 2 {
			b.Fatalf("expected one exact read and one CAS, ranges=%d txns=%d", transport.ranges, transport.transactions)
		}
		total.transactions += transport.transactions
		total.bytes += transport.bytes
		total.requestBytes += transport.requestBytes
	}
	for i, move := range request.Moves {
		x := float64(2)
		if hotStale && i%4 == 0 {
			x = 3
		}
		row, err := store.Get(ctx, move.Entity)
		if err != nil || row.Migration == nil || row.Migration.ID != move.ID || row.Migration.Stage != Transferring ||
			row.State.Position.X != x || row.Migration.Destination.Position.X != x+10 ||
			!bytes.Equal(row.Migration.Destination.Components["private"].Data, private) ||
			len(row.Timers) != 1 || !sameTimers(row.Timers, row.Migration.Timers) {
			b.Fatalf("invalid prepared row %d: migration=%v err=%v", move.Entity, row.Migration != nil, err)
		}
	}
	b.ReportMetric(float64(total.transactions)/float64(b.N), "txn_http/op")
	b.ReportMetric(float64(total.bytes)/float64(b.N), "response_B/op")
	b.ReportMetric(float64(total.requestBytes)/float64(b.N), "request_B/op")
}
