package ghost

import (
	"errors"
	"math"
	"slices"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/spatial"
)

func TestTableOrdersByAuthorityThenVersion(t *testing.T) {
	table := newTestTable(t)
	old := testReplica("west", 2, 5, 4)
	expectUpsert(t, table, old, true, nil)
	expectUpsert(t, table, old, false, nil)
	expectUpsert(t, table, testReplica("west", 2, 4, 2), false, nil)
	expectUpsert(t, table, testReplica("east", 1, 6, 2), false, nil)
	expectUpsert(t, table, testReplica("east", 2, 6, 2), false, ErrAuthorityConflict)
	if ids := table.Query([]foundation.EntityID{8}, pointBounds(4)); !slices.Equal(ids, []foundation.EntityID{8, 1}) {
		t.Fatalf("old position after stale frames: %v", ids)
	}

	expectUpsert(t, table, testReplica("west", 2, 6, 8), true, nil)
	if ids := table.Query(nil, pointBounds(4)); len(ids) != 0 {
		t.Fatalf("ghost still indexed at old position: %v", ids)
	}
	expectUpsert(t, table, testReplica("east", 3, 1, 8), true, nil)
	if got, ok := table.Get(1); !ok || got.Owner != "east" || got.Epoch != 3 || got.View.Version != 1 {
		t.Fatalf("new authority = %+v, %v", got, ok)
	}
	for _, authority := range []struct {
		owner foundation.CellID
		epoch foundation.Epoch
	}{{"west", 2}, {"east", 4}, {"west", 3}} {
		removed, err := table.Remove(1, authority.owner, authority.epoch)
		if err != nil || removed {
			t.Fatalf("mismatched deletion %+v = %v, %v", authority, removed, err)
		}
	}
	if removed, err := table.Remove(1, "east", 3); err != nil || !removed {
		t.Fatalf("current deletion = %v, %v", removed, err)
	}
	if _, found := table.Get(1); found || len(table.Query(nil, pointBounds(8))) != 0 {
		t.Fatal("deleted ghost remains visible")
	}
	if removed, err := table.Remove(1, "east", 3); err != nil || removed {
		t.Fatalf("duplicate deletion = %v, %v", removed, err)
	}
}

func TestTableCopiesComponentMapsAndBytes(t *testing.T) {
	table := newTestTable(t)
	replica := testReplica("west", 1, 1, 2)
	data := []byte{1, 2, 3}
	replica.View.Components = map[string][]byte{"appearance": data}
	expectUpsert(t, table, replica, true, nil)
	data[0] = 9
	replica.View.Components["unused"] = []byte{10}

	copy, ok := table.Get(1)
	if !ok || len(copy.View.Components) != 1 || !slices.Equal(copy.View.Components["appearance"], []byte{1, 2, 3}) {
		t.Fatalf("stored components aliased sender: %v", copy.View.Components)
	}
	copy.View.Components["appearance"][1] = 9
	delete(copy.View.Components, "appearance")
	copy, ok = table.Get(1)
	if !ok || !slices.Equal(copy.View.Components["appearance"], []byte{1, 2, 3}) {
		t.Fatalf("stored components aliased reader: %v", copy.View.Components)
	}
}

func TestTableRejectsInvalidFrames(t *testing.T) {
	table := newTestTable(t)
	for _, tc := range []struct {
		name string
		edit func(*Replica)
	}{
		{"owner", func(r *Replica) { r.Owner = "" }},
		{"epoch", func(r *Replica) { r.Epoch = 0 }},
		{"entity ID", func(r *Replica) { r.View.ID = 0 }},
		{"view version", func(r *Replica) { r.View.Version = 0 }},
		{"kind", func(r *Replica) { r.View.Kind = "" }},
		{"position", func(r *Replica) { r.View.Position.X = math.NaN() }},
		{"component key", func(r *Replica) { r.View.Components = map[string][]byte{"": nil} }},
		{"component size", func(r *Replica) {
			r.View.Components = map[string][]byte{"appearance": make([]byte, entity.MaxComponentBytes+1)}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			replica := testReplica("west", 1, 1, 2)
			tc.edit(&replica)
			expectUpsert(t, table, replica, false, ErrInvalidReplica)
		})
	}
	if _, found := table.Get(1); found || len(table.Query(nil, pointBounds(2))) != 0 {
		t.Fatal("validation failure changed membership")
	}
	if removed, err := table.Remove(1, "west", 0); removed || !errors.Is(err, ErrInvalidReplica) {
		t.Fatalf("invalid deletion = %v, %v", removed, err)
	}
}

func TestTablePreservesIndexOnCoordinateFailure(t *testing.T) {
	table := newTestTable(t)
	expectUpsert(t, table, testReplica("west", 1, 1, math.MaxFloat64), false, foundation.ErrCoordinate)
	if _, found := table.Get(1); found {
		t.Fatal("failed insert installed a ghost")
	}
	expectUpsert(t, table, testReplica("west", 1, 1, 4), true, nil)
	expectUpsert(t, table, testReplica("east", 2, 1, math.MaxFloat64), false, foundation.ErrCoordinate)
	if got, ok := table.Get(1); !ok || got.Owner != "west" || got.Epoch != 1 || got.View.Position.X != 4 {
		t.Fatalf("failed move changed replica: %+v, %v", got, ok)
	}
	if ids := table.Query(nil, pointBounds(4)); !slices.Equal(ids, []foundation.EntityID{1}) {
		t.Fatalf("failed move removed old index entry: %v", ids)
	}
}

func newTestTable(t *testing.T) *Table {
	t.Helper()
	index, err := spatial.NewGrid(2)
	if err != nil {
		t.Fatal(err)
	}
	return New(index)
}

func testReplica(owner foundation.CellID, epoch foundation.Epoch, version foundation.Version, x float64) Replica {
	return Replica{Owner: owner, Epoch: epoch, View: entity.View{
		ID: 1, Kind: "npc", Position: foundation.Vec2{X: x}, Version: version,
	}}
}

func pointBounds(x float64) foundation.Bounds {
	point := foundation.Vec2{X: x}
	return foundation.Bounds{Min: point, Max: point}
}

func expectUpsert(t *testing.T, table *Table, replica Replica, wantChanged bool, wantErr error) {
	t.Helper()
	changed, err := table.Upsert(replica)
	if changed != wantChanged || !errors.Is(err, wantErr) {
		t.Fatalf("Upsert(entity %d owner %q epoch %d version %d) = %v, %v, want %v, %v",
			replica.View.ID, replica.Owner, replica.Epoch, replica.View.Version, changed, err, wantChanged, wantErr)
	}
}
