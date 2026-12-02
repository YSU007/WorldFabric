package profilemesh

import (
	"context"
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/protocol/mesh"
)

func BenchmarkSupplierDeltaJSON250k(b *testing.B) {
	const population, suppliers, pageRows = 250_000, 2, 24_000
	ctx := context.Background()
	initial := make([]supplierCachedRun, suppliers)
	reset := make([][]mesh.ReplicaChange, suppliers)
	delta := make([][]mesh.ReplicaChange, suppliers)
	public := map[string][]byte{"mmo.name": []byte("bot-119999"), "mmo.health": []byte("100")}
	for i := range population {
		supplier := i % suppliers
		view := entity.View{ID: foundation.EntityID(i + 1), Version: 1, Kind: "npc", Components: public,
			Position: foundation.Vec2{X: math.Mod(float64(i)*0.6180339887, 4096), Y: math.Mod(float64(i)*0.4142135623, 4096)}}
		source := &initial[supplier]
		row := supplierRow{view: view, epoch: 1}
		source.rows = append(source.rows, row)
		source.bytes += chargeSupplierRow(row)
		source.sequence = 100
		if i/suppliers%100 == 0 {
			view.Version++
			view.Position.X += 0.01
			delta[supplier] = append(delta[supplier], mesh.ReplicaChange{ID: view.ID,
				Replica: &ghost.Replica{Owner: "cell", Epoch: 1, View: view}})
		}
		reset[supplier] = append(reset[supplier], mesh.ReplicaChange{ID: view.ID,
			Replica: &ghost.Replica{Owner: "cell", Epoch: 1, View: view}})
	}
	encode := func(frames [][]mesh.ReplicaChange, reset bool) ([][][]byte, int) {
		b.Helper()
		encoded := make([][][]byte, len(frames))
		var bytes int
		base := uint64(100)
		if reset {
			base = 0
		}
		for i, changes := range frames {
			pages := (len(changes) + pageRows - 1) / pageRows
			cursor := ""
			if pages > 1 {
				cursor = strings.Repeat("c", 32)
			}
			for page := range pages {
				first := page * pageRows
				wire, err := json.Marshal(mesh.ObservationPage[mesh.ReplicaChange]{Cursor: cursor, Index: uint32(page),
					Pages: uint32(pages), TopologyVersion: 1,
					Replica: &mesh.ReplicaPageVersion{Generation: "incarnation", Reset: reset, Base: base, Sequence: 200},
					Items:   changes[first:min(first+pageRows, len(changes))]})
				if err != nil || len(wire) >= mesh.MaxBody {
					b.Fatalf("invalid benchmark wire page: %d %v", len(wire), err)
				}
				encoded[i] = append(encoded[i], wire)
				bytes += len(wire)
			}
		}
		return encoded, bytes
	}
	fullJSON, fullBytes := encode(reset, true)
	deltaJSON, deltaBytes := encode(delta, false)
	capture := func(payload [][][]byte, warm bool) ([]entity.View, error) {
		fullRuns := make([][]supplierRow, suppliers)
		deltaRuns := make([]supplierCachedRun, suppliers)
		for i, pages := range payload {
			var changes []mesh.ReplicaChange
			for _, wire := range pages {
				var page mesh.ObservationPage[mesh.ReplicaChange]
				if err := json.Unmarshal(wire, &page); err != nil {
					return nil, err
				}
				changes = append(changes, page.Items...)
			}
			if warm {
				run, err := applySupplierFrame(&initial[i], mesh.ReplicaFrame{Base: 100, Sequence: 200, Changes: changes})
				if err != nil {
					return nil, err
				}
				deltaRuns[i] = run
			} else {
				fullRuns[i] = packSupplierRows(changes)
			}
		}
		if warm {
			return mergeDetachedSupplierRuns(ctx, deltaRuns)
		}
		return mergeSupplierRows(ctx, fullRuns)
	}
	want, err := capture(fullJSON, false)
	if err != nil {
		b.Fatal(err)
	}
	got, err := capture(deltaJSON, true)
	if err != nil || len(got) != population || !reflect.DeepEqual(got, want) {
		b.Fatalf("delta changed the capture: got %d rows, err=%v", len(got), err)
	}
	for _, trial := range []struct {
		name    string
		warm    bool
		payload [][][]byte
		bytes   int
	}{{"full", false, fullJSON, fullBytes}, {"delta", true, deltaJSON, deltaBytes}} {
		b.Run(trial.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ReportMetric(float64(trial.bytes), "wire-B/op")
			for range b.N {
				if views, err := capture(trial.payload, trial.warm); err != nil || len(views) != population {
					b.Fatalf("expected a complete capture: got %d rows, err=%v", len(views), err)
				}
			}
		})
	}
}
