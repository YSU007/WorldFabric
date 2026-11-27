package authority

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// Measure from exact source state to independent publication witnesses at
// both ends. Creation, timer registration and the original Tick read are
// shared by both paths and remain outside the measured window.
func BenchmarkNativeDirectTickHandoff(b *testing.B) {
	for _, width := range []int{1, 4, MaxHandoffBatch} {
		b.Run(fmt.Sprintf("entities_%d", width), func(b *testing.B) {
			b.Run("target_commit", func(b *testing.B) { benchmarkNativeDirectTickHandoff(b, width, false, 6) })
			b.Run("direct_commit", func(b *testing.B) { benchmarkNativeDirectTickHandoff(b, width, true, 4) })
		})
	}
}

func benchmarkNativeDirectTickHandoff(b *testing.B, width int, direct bool, wantCalls int) {
	b.StopTimer()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	s, transport, members := nativeHandoffStore(ctx, b)
	source, target := memberIdentity(members[0]), memberIdentity(members[1])
	var measured countedScanHTTP
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		starts := seedTickCohort(b, s, source, width, 64)
		classic := readyFixtureRequest(target, starts, true)
		request := directMotionRequest(b, s, source, target, starts)
		request.Cutoff, request.Step = classic.Cutoff, classic.Step
		before := *transport
		b.StartTimer()
		var err error
		if direct {
			err = s.CommitDirectTickHandoffBatch(ctx, target, request)
		} else {
			var prepared TickHandoffPreparation
			prepared, err = s.BeginTickHandoffBatch(ctx, source, classic)
			if err == nil {
				err = s.FinalizeTickHandoffBatch(ctx, target, source, classic.Moves, prepared.Revision)
			}
		}
		if err == nil {
			_, err = s.ConfirmFinalizedTickHandoffBatch(ctx, target, source, classic.Moves)
		}
		var rows []Record
		if err == nil {
			rows, err = s.ConfirmFinalizedTickHandoffBatch(ctx, target, source, classic.Moves)
		}
		b.StopTimer()
		if err != nil || len(rows) != width {
			b.Fatalf("confirm transfer: %d rows, %v", len(rows), err)
		}
		for i, row := range rows {
			old := starts[i].Expected
			if identity(row.Authority) != target || row.Authority.Epoch != old.Authority.Epoch+1 || row.Migration == nil ||
				row.Migration.ID != classic.Moves[i].ID || row.Migration.Stage != Committed ||
				row.State.Position.X != 12 || row.State.Version != old.State.Version+1 || !sameTimers(row.Timers, old.Timers) {
				b.Fatalf("invalid outcome for entity %d", old.Authority.Entity)
			}
		}
		calls := transport.transactions - before.transactions
		if calls != wantCalls || transport.ranges != before.ranges {
			b.Fatalf("got %d transactions and %d ranges, want %d transactions and no ranges", calls, transport.ranges-before.ranges, wantCalls)
		}
		measured.transactions += calls
		measured.requestBytes += transport.requestBytes - before.requestBytes
		measured.bytes += transport.bytes - before.bytes
	}
	b.ReportMetric(float64(measured.transactions)/float64(b.N), "txn_http/op")
	b.ReportMetric(float64(measured.requestBytes)/float64(b.N), "request_B/op")
	b.ReportMetric(float64(measured.bytes)/float64(b.N), "response_B/op")
}
