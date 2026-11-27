package authority

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"reflect"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/protocol/mesh"
)

// BenchmarkNativeGuardedVelocityBatch measures one cohort of fresh, independent
// MMO velocity commands on an isolated etcd endpoint. Seeding, command creation,
// and verification against canonical storage are outside the timer.
func BenchmarkNativeGuardedVelocityBatch(b *testing.B) {
	endpoint := os.Getenv("DWE_BENCH_ETCD")
	if endpoint == "" {
		b.Skip("DWE_BENCH_ETCD points at an isolated etcd leader")
	}
	for _, width := range []int{1, 4, MaxGuardedVelocityBatch} {
		b.Run(fmt.Sprintf("width=%d", width), func(b *testing.B) {
			for _, mode := range []string{"scalar", "batch"} {
				b.Run(mode, func(b *testing.B) {
					benchmarkNativeGuardedVelocity(b, endpoint, width, mode == "batch")
				})
			}
		})
	}
}

func benchmarkNativeGuardedVelocity(b *testing.B, endpoint string, width int, batch bool) {
	b.Helper()
	b.StopTimer()
	ctx := context.Background()
	traffic := new(countedScanHTTP)
	kv, err := authoritykv.NewEtcd([]string{endpoint}, &http.Client{Transport: traffic})
	if err != nil {
		b.Fatal(err)
	}
	suffix, err := newFence()
	if err != nil {
		b.Fatal(err)
	}
	store, err := New(kv, "native-guarded-velocity-"+suffix)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := store.EnsureRevisionedWorkIndex(ctx); err != nil {
		b.Fatal(err)
	}
	member := mesh.Member{Node: "one", Cell: "west", Incarnation: "bench", Endpoint: "http://127.0.0.1:10001"}
	if err := store.Attach(ctx, member); err != nil {
		b.Fatal(err)
	}
	bounds := foundation.Bounds{
		Min: foundation.Vec2{X: -16, Y: -16}, Max: foundation.Vec2{X: 16, Y: 16},
	}
	if _, err := store.EnsureTopology(ctx, bounds, []mesh.Assignment{{Node: member.Node, Cell: member.Cell, Bounds: bounds}}); err != nil {
		b.Fatal(err)
	}
	actor := memberIdentity(member)
	seed := make([]Record, width)
	lastRevision := make([]int64, width)
	for i := range seed {
		record, err := store.Create(ctx, actor, entity.Spec{
			Kind:     mmo.KindPlayer,
			Position: foundation.Vec2{X: float64(i)},
			Velocity: foundation.Vec2{X: -2},
			Components: map[string]entity.Component{
				mmo.NameKey:   {Public: true, Data: []byte(fmt.Sprintf("Player %d", i))},
				mmo.HealthKey: {Public: true, Data: []byte("100")},
			},
		})
		if err != nil {
			b.Fatal(err)
		}
		seed[i], lastRevision[i] = record, record.Revision
	}
	operations := make([]GuardedVelocityBatchOperation, width)
	scalar := make([]GuardedVelocityBatchResult, width)
	verifyKeys := make([]string, 2*width)
	condition := entity.PublicUintCondition{Kind: mmo.KindPlayer, Key: mmo.HealthKey, NonZero: true}
	wantRequests := 2 * width
	if batch {
		wantRequests = 2
	}
	*traffic = countedScanHTTP{}
	b.ReportAllocs()
	b.ResetTimer()
	for step := range b.N {
		for i, record := range seed {
			id := record.Authority.Entity
			command := entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2 - 4*float64(step%2)}}
			payload, err := json.Marshal(command)
			if err != nil {
				b.Fatal(err)
			}
			key := commandKey(fmt.Sprintf("command:velocity/%08d/%02d", step, i), string(payload))
			operations[i] = GuardedVelocityBatchOperation{Key: key, Command: command, Condition: condition}
			verifyKeys[2*i], verifyKeys[2*i+1] = store.recordKey(id), store.receiptKey(id, key.ID)
		}
		before := *traffic
		results := scalar
		b.StartTimer()
		if batch {
			results, err = store.CommitGuardedVelocityBatch(ctx, actor, member.Cell, operations)
		} else {
			for i, operation := range operations {
				result := &results[i]
				result.Record, result.Replayed, result.Err = store.CommitGuardedLocalVelocity(
					ctx, actor, member.Cell, operation.Key, operation.Command, operation.Condition)
			}
		}
		b.StopTimer()
		after := *traffic
		if err != nil || len(results) != width {
			b.Fatalf("commit returned %d results, err=%v", len(results), err)
		}
		if ranges, txns := after.ranges-before.ranges, after.transactions-before.transactions; ranges != 0 || txns != wantRequests {
			b.Fatalf("cohort %d used %d range and %d transaction HTTP calls, want 0 and %d", step, ranges, txns, wantRequests)
		}
		persisted, err := kv.GetMany(ctx, verifyKeys)
		if err != nil || len(persisted) != len(verifyKeys) {
			b.Fatalf("cohort %d stored %d of %d required rows, err=%v", step, len(persisted), len(verifyKeys), err)
		}
		for i, operation := range operations {
			result := results[i]
			if result.Err != nil || result.Replayed || result.Record.Revision <= lastRevision[i] {
				b.Fatalf("command %d/%d did not confirm a fresh write: %+v", step, i, result)
			}
			revision := result.Record.Revision
			if i > 0 {
				previous := results[i-1].Record.Revision
				if (batch && revision != previous) || (!batch && revision <= previous) {
					b.Fatalf("unexpected adjacent commit revisions: %d then %d (batch=%t)", previous, revision, batch)
				}
			}
			wantState := seed[i].State
			wantState.Version += foundation.Version(step + 1)
			wantState.Velocity = operation.Command.Vector
			canonical, err := decodeRecord(persisted[2*i])
			if err != nil || !reflect.DeepEqual(result.Record, canonical) || !reflect.DeepEqual(canonical.State, wantState) ||
				canonical.Authority != seed[i].Authority || canonical.Fencing != seed[i].Fencing {
				b.Fatalf("command %d/%d did not persist expected authority and state: %+v, %v", step, i, canonical, err)
			}
			receipt, err := readReceipt(persisted[2*i+1], operation.Command.Target, operation.Key.ID)
			if err != nil || receipt.Revision != revision || receipt.Digest != operation.Key.Digest ||
				receipt.Outcome != Applied || receipt.Owner != actor.Node || receipt.Epoch != canonical.Authority.Epoch ||
				receipt.Version != wantState.Version || receipt.ViewVersion != wantState.ViewVersion ||
				!reflect.DeepEqual(receipt.Effect, &operation.Command) {
				b.Fatalf("command %d/%d did not persist the command receipt atomically: %+v, %v", step, i, receipt, err)
			}
			lastRevision[i] = revision
		}
		*traffic = after // The validation transaction is outside the reported request count.
	}
	b.ReportMetric(float64(width), "commands/op")
	b.ReportMetric(float64(traffic.transactions)/float64(b.N), "txn_http/op")
	b.ReportMetric(float64(traffic.transactions)/float64(b.N*width), "http/command")
	b.ReportMetric(float64(traffic.requestBytes)/float64(b.N), "request_B/op")
	b.ReportMetric(float64(traffic.bytes)/float64(b.N), "response_B/op")
}
