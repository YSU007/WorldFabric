package authority

import (
	"context"
	"fmt"
	"testing"

	"distributed_world_engine/internal/authoritykv"
)

func BenchmarkBeginHandoffGroup(b *testing.B) {
	for _, mode := range []string{"scalar", "batch"} {
		b.Run(mode, func(b *testing.B) {
			ctx := context.Background()
			kv := &handoffKV{Memory: authoritykv.NewMemory()}
			s, source, target := setupTopology(b, kv)
			entries := batchStarts(b, s, source, target, MaxHandoffBatch)
			prepared := make([]Record, len(entries))
			totalReads, totalWrites := 0, 0
			b.ReportAllocs()
			b.ResetTimer()
			for attempt := range b.N {
				kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
				if mode == "batch" {
					var err error
					prepared, err = s.BeginBatch(ctx, source, entries)
					if err != nil {
						b.Fatal(err)
					}
				} else {
					for i, entry := range entries {
						row, err := s.Begin(ctx, source, entry.Expected, entry.Request)
						if err != nil {
							b.Fatal(err)
						}
						prepared[i] = row
					}
				}
				totalReads += kv.batchReads + kv.pointReads
				totalWrites += kv.writes
				if attempt == b.N-1 {
					break
				}
				b.StopTimer()
				for i, row := range prepared {
					id, move := row.Authority.Entity, row.Migration.ID
					prior, err := s.Advance(ctx, source, id, move, Aborted)
					if err != nil {
						b.Fatal(err)
					}
					entries[i].Expected = prior
					entries[i].Request.ID = fmt.Sprintf("move-%d-%d", i, attempt)
				}
				b.StartTimer()
			}
			b.ReportMetric(float64(totalReads)/float64(b.N), "reads/group")
			b.ReportMetric(float64(totalWrites)/float64(b.N), "writes/group")
		})
	}
}
