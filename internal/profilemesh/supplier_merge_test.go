package profilemesh

import (
	"cmp"
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/protocol/mesh"
)

func sortSupplierReference(sets [][]mesh.ReplicaChange) []entity.View {
	var views []entity.View
	var epochs []foundation.Epoch
	byID := make(map[foundation.EntityID]int)
	for _, changes := range sets {
		for _, change := range changes {
			replica := change.Replica
			index, exists := byID[change.ID]
			if !exists {
				byID[change.ID] = len(views)
				views = append(views, replica.View)
				epochs = append(epochs, replica.Epoch)
			} else if replica.Epoch > epochs[index] || (replica.Epoch == epochs[index] && replica.View.Version > views[index].Version) {
				views[index], epochs[index] = replica.View, replica.Epoch
			}
		}
	}
	slices.SortFunc(views, func(a, b entity.View) int { return cmp.Compare(a.ID, b.ID) })
	return views
}

func supplierChange(id foundation.EntityID, epoch foundation.Epoch, version foundation.Version, kind string) mesh.ReplicaChange {
	return mesh.ReplicaChange{ID: id, Replica: &ghost.Replica{Epoch: epoch, View: entity.View{ID: id, Version: version, Kind: kind}}}
}

func mergeTestSuppliers(ctx context.Context, changes [][]mesh.ReplicaChange) ([]entity.View, error) {
	runs := make([][]supplierRow, len(changes))
	for i, changes := range changes {
		runs[i] = packSupplierRows(changes)
	}
	return mergeSupplierRows(ctx, runs)
}

func TestSupplierMergeUsesManifestOrderAndAuthorityPrecedence(t *testing.T) {
	const last = ^foundation.EntityID(0)
	ctx := context.Background()
	input := [][]mesh.ReplicaChange{
		{supplierChange(2, 1, 5, "tie-earlier"), supplierChange(3, 10, 1, "keep-epoch"), supplierChange(5, 1, 5, "old-version")},
		nil,
		{supplierChange(1, 1, 1, "first"), supplierChange(2, 1, 5, "tie-later"),
			supplierChange(3, 1, 100, "old-epoch"), supplierChange(5, 1, 6, "new-version"), supplierChange(last, 1, 1, "last")},
		{supplierChange(5, 1, 6, "tie-latest"), supplierChange(last, 2, 1, "last-new-epoch")},
		nil,
	}
	want := sortSupplierReference(input)
	got, err := mergeTestSuppliers(ctx, input)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("ordered merge changed selection: got %+v, want %+v (%v)", got, want, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if result, err := mergeTestSuppliers(canceled, input); result != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled merge returned views: %+v (%v)", result, err)
	}
	for _, test := range [][][]mesh.ReplicaChange{nil, {nil}, {input[0]}} {
		got, err := mergeTestSuppliers(ctx, test)
		if want := sortSupplierReference(test); err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("single or empty set got %+v, want %+v (%v)", got, want, err)
		}
	}
}

func TestSupplierMergeReleasesRunsAndExcessOutputReserve(t *testing.T) {
	const unique = 4_096
	runs := make([][]supplierRow, mesh.MaxStickyAssignments)
	for i := range runs {
		runs[i] = make([]supplierRow, unique)
		for j := range runs[i] {
			view := entity.View{ID: foundation.EntityID(j + 1), Version: 1}
			runs[i][j] = supplierRow{view: view, epoch: 1}
		}
	}
	first := runs[0]
	got, err := mergeSupplierRows(context.Background(), runs)
	if err != nil || len(got) != unique || cap(got) > unique+unique/8 {
		t.Fatalf("overlap retained an oversized output after merge: len=%d cap=%d err=%v", len(got), cap(got), err)
	}
	for i, run := range runs {
		if run != nil {
			t.Fatalf("completed supplier %d still held its run", i)
		}
	}
	for _, row := range first {
		if row.view.ID != 0 {
			t.Fatal("consumed run retained source rows")
		}
	}
}

func BenchmarkSupplierMergeMillion(b *testing.B) {
	const rows, suppliers = 1_000_000, 8
	fanout := make([][]mesh.ReplicaChange, suppliers)
	for i := range fanout {
		fanout[i] = make([]mesh.ReplicaChange, 0, rows/suppliers)
	}
	for id := 1; id <= rows; id++ {
		// Mix mostly disjoint interleaved rows and occasional duplicates from
		// a different owner. Source ID order stays monotonic.
		supplier := (id*30707 + id/277) % suppliers
		row := supplierChange(foundation.EntityID(id), 1, 1, "npc")
		fanout[supplier] = append(fanout[supplier], row)
		if id%257 == 0 {
			other := (supplier + 3) % suppliers
			fanout[other] = append(fanout[other], supplierChange(row.ID, 2, 1, "new"))
		}
	}
	ctx := context.Background()
	// Check all rows before timing either implementation.
	expected := sortSupplierReference(fanout)
	got, err := mergeTestSuppliers(ctx, fanout)
	if err != nil || len(got) != rows || !reflect.DeepEqual(got, expected) {
		b.Fatalf("merge result differs from reference, len=%d, err=%v", len(got), err)
	}
	b.Run("map_sort", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if out := sortSupplierReference(fanout); len(out) != rows {
				b.Fatal("incorrect reference")
			}
		}
	})
	b.Run("packed_merge", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if out, err := mergeTestSuppliers(ctx, fanout); len(out) != rows || err != nil {
				b.Fatalf("incorrect merge: %v", err)
			}
		}
	})
}
