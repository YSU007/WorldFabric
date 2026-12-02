package profilemesh

import (
	"context"
	"math"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/protocol/mesh"
)

// The wire decode and manifest round trips are common to both paths and
// excluded. Both paths patch eight immutable supplier runs and materialize
// the same selected rows before constructing the query frame.
func BenchmarkSupplierIndexedFrameMillion(b *testing.B) {
	const population, suppliers = 1_000_000, 8
	ctx := context.Background()
	initial := make([]supplierCachedRun, suppliers)
	frames := make([]mesh.ReplicaFrame, suppliers)
	public := map[string][]byte{"mmo.name": []byte("bot-119999"), "mmo.health": []byte("100")}
	const perSupplier = population / suppliers
	for i := range suppliers {
		initial[i].rows = make([]supplierRow, 0, perSupplier)
		initial[i].sequence = 1
		frames[i] = mesh.ReplicaFrame{Base: 1, Sequence: 2}
	}
	for i := range population {
		supplier := i % suppliers
		view := entity.View{ID: foundation.EntityID(i + 1), Version: 1, Kind: "npc", Components: public,
			Position: foundation.Vec2{X: math.Mod(float64(i)*0.6180339887, 4096), Y: math.Mod(float64(i)*0.4142135623, 4096)}}
		row := supplierRow{view: view, epoch: 1}
		initial[supplier].rows = append(initial[supplier].rows, row)
		initial[supplier].bytes += chargeSupplierRow(row)
		if i/suppliers%100 == 0 {
			view.Version++
			view.Position.X += 0.01
			frames[supplier].Changes = append(frames[supplier].Changes, mesh.ReplicaChange{
				ID: view.ID, Replica: &ghost.Replica{Owner: "cell", Epoch: 1, View: view},
			})
		}
	}
	baseline, err := indexSupplierRuns(ctx, initial, nil)
	if err != nil || baseline.Len() != population {
		b.Fatalf("invalid initial inventory: %v", err)
	}
	buildPatched := func(t *testing.B, indexed bool) []supplierCachedRun {
		patched := make([]supplierCachedRun, suppliers)
		for i, frame := range frames {
			run, err := applySupplierFrame(&initial[i], frame)
			if err != nil {
				t.Fatal(err)
			}
			if indexed {
				run.changed = make([]foundation.EntityID, len(frame.Changes))
				for i, change := range frame.Changes {
					run.changed[i] = change.ID
				}
			}
			patched[i] = run
		}
		return patched
	}
	b.Run("detached", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			views, err := mergeDetachedSupplierRuns(ctx, buildPatched(b, false))
			if err != nil || len(views) != population {
				b.Fatalf("detached result changed rows: %d %v", len(views), err)
			}
			points := make([]spatial.Point, len(views))
			byID := make(map[foundation.EntityID]int, len(views))
			for i, view := range views {
				points[i] = spatial.Point{ID: view.ID, Position: view.Position}
				byID[view.ID] = i
			}
			pointTree, err := spatial.NewPointTree(points)
			if err != nil || pointTree == nil || len(byID) != population || views[byID[1]].Version != 2 || views[byID[9]].Version != 1 {
				b.Fatalf("detached frame lost a patch: %v", err)
			}
		}
	})
	b.Run("indexed", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			indexed, err := indexSupplierRuns(ctx, buildPatched(b, true), baseline)
			if err != nil || indexed.Len() != population {
				b.Fatalf("indexed result changed rows: %v", err)
			}
			checkIndexedFrame(b, indexed)
		}
	})
}

func checkIndexedFrame(b *testing.B, indexed *profile.IndexedSnapshot) {
	changed, updated := indexed.View(1)
	unchanged, preserved := indexed.View(9)
	if !updated || !preserved || changed.Version != 2 || unchanged.Version != 1 {
		b.Fatal("indexed frame lost a patch")
	}
}
