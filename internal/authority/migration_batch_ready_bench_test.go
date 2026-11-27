package authority

import (
	"context"
	"fmt"
	"testing"
	"time"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func BenchmarkPeerHandoffReadyReturnPolicy(b *testing.B) {
	benchmarkPeerHandoffReadyPolicies(b, false)
}

func BenchmarkNativePeerHandoffReadyReturnPolicy(b *testing.B) {
	benchmarkPeerHandoffReadyPolicies(b, true)
}

func benchmarkPeerHandoffReadyPolicies(b *testing.B, native bool) {
	for _, payloadBytes := range []int{64, 2048} {
		b.Run(fmt.Sprintf("private_%dB", payloadBytes), func(b *testing.B) {
			b.Run("returning", func(b *testing.B) { benchmarkPeerHandoffReady(b, native, payloadBytes, true) })
			b.Run("ack_only", func(b *testing.B) { benchmarkPeerHandoffReady(b, native, payloadBytes, false) })
		})
	}
}

func benchmarkPeerHandoffReady(b *testing.B, native bool, payloadBytes int, returnRecords bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	var store *Store
	var source, target mesh.Identity
	var transport *countedScanHTTP
	if native {
		var members [2]mesh.Member
		store, transport, members = nativeHandoffStore(ctx, b)
		source, target = memberIdentity(members[0]), memberIdentity(members[1])
	} else {
		store, source, target = setupTopology(b, authoritykv.NewMemory())
	}
	refs := seedPeerReadyBatch(b, store, source, target, MaxHandoffBatch, payloadBytes)
	var reset []authoritykv.Write
	for _, ref := range refs {
		key := store.recordKey(ref.Entity)
		value, found, err := store.kv.Get(ctx, key)
		if err != nil || !found {
			b.Fatalf("capture Transferring fixture row: %t, %v", found, err)
		}
		reset = append(reset, authoritykv.Write{Key: key, Data: value.Data}, authoritykv.Write{Key: store.workKey(target.Node, ref.Entity), Delete: true})
	}
	var requests int
	b.ReportAllocs()
	b.StopTimer()
	b.ResetTimer()
	for round := range b.N {
		if round != 0 {
			// Reset only the fixture rows in the isolated test namespace.
			if applied, err := store.kv.Transact(ctx, nil, reset); err != nil || !applied {
				b.Fatalf("rewind the Ready fixture: %t, %v", applied, err)
			}
		}
		before := 0
		if transport != nil {
			before = transport.transactions
		}
		b.StartTimer()
		var err error
		if returnRecords {
			_, err = store.AdvanceBatch(ctx, target, source, target, refs, TargetReady)
		} else {
			err = store.MarkHandoffBatchReady(ctx, target, source, refs)
		}
		b.StopTimer()
		if err != nil {
			b.Fatal(err)
		}
		if transport != nil {
			requests += transport.transactions - before
		}
	}
	if transport != nil {
		b.ReportMetric(float64(requests)/float64(b.N), "txn_http/op")
	}
	for _, ref := range refs {
		row, err := store.Get(ctx, ref.Entity)
		if err != nil || row.Migration == nil || row.Migration.Stage != TargetReady || row.Migration.ID != ref.ID {
			b.Fatalf("final Ready was not durable: %v", err)
		}
	}
}
