package meshreplica

import (
	"math"
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/protocol/mesh"
)

const candidateBenchmarkRows = 13_750

func BenchmarkFeedCandidateReset(b *testing.B) {
	rows := benchmarkCandidateReplicas()
	scan, indexed := candidateFeedPair(b, 64, 16)
	for _, feed := range []*Feed{scan, indexed} {
		if err := feed.Publish(rows); err != nil {
			b.Fatal(err)
		}
	}
	small := mesh.ReplicaRequest{Bounds: candidateBounds(480, 400, 512, 432), GlobalKind: "troop"}
	large := mesh.ReplicaRequest{Bounds: candidateBounds(0, 0, 960, 840), GlobalKind: "troop"}
	benchmarkCandidateResets(b, "small", scan, indexed, small, true)
	benchmarkCandidateResets(b, "large", scan, indexed, large, false)

	mask, err := interest.NewChunkCoverage(foundation.GridCoord{}, foundation.GridCoord{X: 511, Y: 511}, 16)
	if err != nil {
		b.Fatal(err)
	}
	for _, coord := range []foundation.GridCoord{{X: 30, Y: 25}, {X: 60, Y: 50}} {
		if err := mask.Set(coord, coord); err != nil {
			b.Fatal(err)
		}
	}
	benchmarkCandidateResets(b, "sparse-mask", scan, indexed, mesh.ReplicaRequest{
		Bounds: candidateBounds(0, 0, 8191, 8191), ChunkCoverage: mask, GlobalKind: "troop",
	}, true)

	// The extreme finite coordinate is valid for Feed but exceeds the grid.
	// Time subsequent resets after accepting the same overflow patch in both feeds.
	overflow := rows[len(rows)-1]
	overflow.View.Version++
	overflow.View.Position.X = math.MaxFloat64
	candidatePatch(b, scan, indexed, []mesh.ReplicaChange{{ID: overflow.View.ID, Replica: &overflow}})
	checkCandidateParity(b, scan, indexed, mesh.ReplicaRequest{
		Bounds: candidateBounds(overflow.View.Position.X, overflow.View.Position.Y,
			overflow.View.Position.X, overflow.View.Position.Y),
	}, false)
	benchmarkCandidateResets(b, "small-after-grid-overflow", scan, indexed, small, false)
}

func benchmarkCandidateResets(b *testing.B, name string, scan, indexed *Feed, request mesh.ReplicaRequest, expectIndexed bool) {
	b.Helper()
	want := len(checkCandidateParity(b, scan, indexed, request, expectIndexed))
	if name == "large" {
		if want < candidateBenchmarkRows*9/10 {
			b.Fatalf("large viewport covers only %d rows", want)
		}
	} else if want < 69 || want > 200 {
		b.Fatalf("small viewport must cover spatial rows and its global troop cohort, got %d rows", want)
	}
	for _, variant := range []struct {
		name string
		feed *Feed
	}{
		{"scan", scan},
		{"indexed", indexed},
	} {
		b.Run(name+"/"+variant.name, func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				frame, err := variant.feed.Frame(request)
				if err != nil || !frame.Reset || len(frame.Changes) != want {
					b.Fatalf("reset = %t, rows = %d, want %d, error = %v", frame.Reset, len(frame.Changes), want, err)
				}
			}
			b.ReportMetric(float64(want), "replicas/op")
		})
	}
}

func BenchmarkFeedCandidatePatch(b *testing.B) {
	const patchRows = 96
	rows := benchmarkCandidateReplicas()
	scan, indexed := candidateFeedPair(b, 64, 16)
	for _, feed := range []*Feed{scan, indexed} {
		if err := feed.Publish(rows); err != nil {
			b.Fatal(err)
		}
	}
	updates := slices.Clone(rows[:patchRows])
	patch := make([]mesh.ReplicaChange, len(updates))
	for i := range updates {
		patch[i] = mesh.ReplicaChange{ID: updates[i].View.ID, Replica: &updates[i]}
	}
	prepare := func(try int) {
		for i := range updates {
			updates[i].View.Version = foundation.Version(try + 2)
			updates[i].View.Position.X = rows[i].View.Position.X + float64((try+1)%2)*16
		}
	}
	prepare(0)
	candidatePatch(b, scan, indexed, patch)
	request := mesh.ReplicaRequest{Bounds: candidateBounds(8, 0, 32, 8), GlobalKind: "troop"}
	checkCandidateParity(b, scan, indexed, request, true)
	request.Generation, request.After = "candidate", 1
	if frame := checkCandidateFrame(b, scan, indexed, request); frame.Reset || frame.Sequence != 2 || len(frame.Changes) == 0 {
		b.Fatalf("patch fixture produced no regional delta: %+v", frame)
	}

	for _, name := range []string{"scan", "indexed"} {
		b.Run(name, func(b *testing.B) {
			scan, indexed := candidateFeedPair(b, 64, 16)
			feed := scan
			if name == "indexed" {
				feed = indexed
			}
			if err := feed.Publish(rows); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for try := range b.N {
				prepare(try)
				if err := feed.ApplyChanges(patch); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(patchRows, "replicas/op")
		})
	}
}

func benchmarkCandidateReplicas() []ghost.Replica {
	rows := make([]ghost.Replica, candidateBenchmarkRows)
	for i := range rows {
		x, y := float64((i%125)*8), float64((i/125)*8)
		replica := testReplica(foundation.EntityID(i+1), 1, x)
		replica.View.Position.Y = y
		replica.View.Kind = "resource"
		replica.View.Components = map[string][]byte{"slg.name": []byte("iron"), "slg.amount": []byte("50")}
		if i%200 == 0 {
			replica.View.Kind = "troop"
			replica.View.Components = map[string][]byte{
				"slg.name": []byte("patrol"), "slg.owner": []byte("north"), "slg.units": []byte("100"),
				"slg.route": []byte("short fixture trajectory"),
			}
		}
		rows[i] = replica
	}
	return rows
}
