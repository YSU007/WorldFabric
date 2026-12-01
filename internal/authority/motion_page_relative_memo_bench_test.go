package authority

import (
	"testing"

	"distributed_world_engine/engine/foundation"
)

// BenchmarkRelativeMotionMemo isolates the applyPage read boundary. Each
// iteration samples 625 moving rows, matching a balanced 5,000 movers over
// eight Workers. It omits storage, decoding and stationary inventory.
func BenchmarkRelativeMotionMemo(b *testing.B) {
	for _, pattern := range []struct {
		name string
		cold bool
	}{
		{name: "velocity-input-every-100-ticks"},
		{name: "fresh-base-every-tick", cold: true},
	} {
		for _, memo := range []bool{false, true} {
			mode := "full"
			if memo {
				mode = "memo"
			}
			b.Run(pattern.name+"/"+mode, func(b *testing.B) {
				store := &motionPageStore{relativeBounds: &topologyBounds}
				if memo {
					store.enableRelativePages("memo/", topologyBounds)
				}
				const movers = 625
				type sample struct {
					base Record
					page motionPageValue
				}
				rows := make([]sample, movers)
				for i := range rows {
					base := relativeMemoAnchor()
					base.Authority.Entity, base.State.ID = foundation.EntityID(i+1), foundation.EntityID(i+1)
					base.State.Position.X = 2 + float64(i%100)/100
					base.State.Velocity.X = .25 + float64(i%30)/100
					entry := relativeMemoRow(b, base, 1)
					rows[i] = sample{base: base, page: relativeMemoPage(base, entry)}
				}
				b.ReportAllocs()
				b.ResetTimer()
				for tick := range b.N {
					steps := uint8(tick%100) + 1
					if pattern.cold {
						steps = 50
					}
					for i := range rows {
						row := &rows[i]
						if pattern.cold || steps == 1 {
							row.base.Revision += 1 + int64(maxReplayMotionSteps)
						}
						entry := &row.page.page.rows[0]
						entry.steps, entry.baseRevision = steps, row.base.Revision
						entry.version = row.base.State.Version + foundation.Version(steps)
						entry.viewVersion = row.base.State.ViewVersion + foundation.Version(steps)
						row.page.check.Revision = row.base.Revision + int64(steps)
						if _, err := store.applyPage(row.base, row.page); err != nil {
							b.Fatal(err)
						}
					}
				}
				b.StopTimer()
				if memo {
					stats := store.relativeReplay.stats()
					rowsExamined := float64(stats.rows)
					b.ReportMetric(float64(stats.iterations)/rowsExamined, "iterations/row")
					b.ReportMetric(float64(stats.hits)/rowsExamined, "hits/row")
				}
			})
		}
	}
}
