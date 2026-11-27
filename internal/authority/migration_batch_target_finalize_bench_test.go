package authority

import (
	"context"
	"fmt"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
)

func BenchmarkNativeTargetFinalize(b *testing.B) {
	for _, width := range []int{1, MaxHandoffBatch} {
		b.Run(fmt.Sprintf("entities_%d", width), func(b *testing.B) {
			b.Run("classic", func(b *testing.B) { benchmarkNativeTargetFinalize(b, width, false) })
			b.Run("target_commit", func(b *testing.B) { benchmarkNativeTargetFinalize(b, width, true) })
		})
	}
}

// Measure the complete authority store sequence after Prepare, including
// publication witnesses on the target and source when the protocol needs them.
func benchmarkNativeTargetFinalize(b *testing.B, width int, targetCommit bool) {
	b.StopTimer()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	s, transport, members := nativeHandoffStore(ctx, b)
	source, target := memberIdentity(members[0]), memberIdentity(members[1])
	var measured countedScanHTTP
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		request, prepared := seedTickHandoffBatch(b, s, source, target, width, 64, targetCommit)
		before := *transport
		ids := make([]foundation.EntityID, len(request.Moves))
		for i, move := range request.Moves {
			ids[i] = move.Entity
		}
		b.StartTimer()
		var rows []Record
		var err error
		if targetCommit {
			err = s.FinalizeTickHandoffBatch(ctx, target, source, request.Moves, prepared.Revision)
			if err == nil {
				_, err = s.ConfirmFinalizedTickHandoffBatch(ctx, target, source, request.Moves)
			}
			if err == nil {
				rows, err = s.ReadHandoffBatch(ctx, ids)
			}
		} else {
			err = s.MarkHandoffBatchReady(ctx, target, source, request.Moves)
			if err == nil {
				_, err = s.CommitTickHandoffBatch(ctx, source, source, target, request.Moves, prepared)
			}
			if err == nil {
				rows, err = s.ConfirmHandoffBatch(ctx, target, source, request.Moves)
			}
		}
		b.StopTimer()
		if err != nil || len(rows) != width {
			b.Fatalf("confirm transfer: %d rows, %v", len(rows), err)
		}
		for i, row := range rows {
			if identity(row.Authority) != target || row.Migration == nil ||
				row.Migration.ID != request.Moves[i].ID || row.Migration.Stage != Committed {
				b.Fatalf("invalid outcome: %+v", row)
			}
		}
		calls := transport.transactions - before.transactions
		if calls != 4 || transport.ranges != before.ranges {
			b.Fatalf("post-Prepare storage requests = %d transactions, %d ranges", calls, transport.ranges-before.ranges)
		}
		measured.transactions += calls
		measured.requestBytes += transport.requestBytes - before.requestBytes
		measured.bytes += transport.bytes - before.bytes
	}
	b.ReportMetric(float64(measured.transactions)/float64(b.N), "txn_http/op")
	b.ReportMetric(float64(measured.requestBytes)/float64(b.N), "request_B/op")
	b.ReportMetric(float64(measured.bytes)/float64(b.N), "response_B/op")
}
