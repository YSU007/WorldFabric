package entity

import (
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
)

func TestRecordVersionsAndCopies(t *testing.T) {
	source := []byte{1}
	r, err := NewRecord(1, Spec{Kind: "test", Components: map[string]Component{
		"visible": {Public: true, Data: source}, "secret": {Data: []byte{8}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	source[0] = 99
	view := r.View()
	if len(view.Components) != 1 || !slices.Equal(view.Components["visible"], []byte{1}) {
		t.Fatalf("public view = %+v", view)
	}
	view.Components["visible"][0] = 90
	snapshot := r.Snapshot()
	snapshot.Components["secret"].Data[0] = 90
	if actual := r.Snapshot(); actual.Components["secret"].Data[0] != 8 || actual.Components["visible"].Data[0] != 1 {
		t.Fatal("snapshot or view aliased authority")
	}
	command := Command{Target: 1, Kind: SetVelocity, Vector: foundation.Vec2{X: 1}}
	for range 2 {
		if err := r.Apply(command); err != nil {
			t.Fatal(err)
		}
	}
	if got := r.Snapshot(); got.Version != 2 || got.ViewVersion != 1 {
		t.Fatalf("velocity or no-op changed unexpected version: %+v", got)
	}
	if err := r.Apply(Command{Target: 1, Kind: SetComponent, Key: "visible", Component: Component{Data: []byte{1}}}); err != nil {
		t.Fatal(err)
	}
	if got := r.View(); got.Version != 2 || len(got.Components) != 0 {
		t.Fatalf("public-to-private change = %+v", got)
	}
}
