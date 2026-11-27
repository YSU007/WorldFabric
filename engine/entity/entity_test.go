package entity

import (
	"errors"
	"math"
	"reflect"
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

func TestSnapshotPublicViewMatchesRestoredViewAndDetachesData(t *testing.T) {
	snapshot := Snapshot{ID: 42, Version: 5, ViewVersion: 3, Spec: Spec{
		Kind: "unit", Position: foundation.Vec2{X: 7},
		Components: map[string]Component{
			"visible": {Public: true, Data: []byte("public")},
			"secret":  {Data: []byte("private")},
		},
	}}
	restored, err := Restore(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	got, err := snapshot.PublicView()
	if err != nil || !reflect.DeepEqual(got, restored.View()) {
		t.Fatalf("projection %+v, want %+v, error=%v", got, restored.View(), err)
	}
	if got.ID != 42 || got.Kind != "unit" || got.Version != 3 || got.Position != snapshot.Position ||
		len(got.Components) != 1 || string(got.Components["visible"]) != "public" {
		t.Fatalf("unexpected public projection %+v", got)
	}
	snapshot.Components["visible"].Data[0] = 'o'
	if string(got.Components["visible"]) != "public" {
		t.Fatal("snapshot mutation leaked into the public view")
	}
	got.Components["visible"][1] = 'o'
	if string(snapshot.Components["visible"].Data) != "oublic" {
		t.Fatal("view mutation leaked back into the snapshot")
	}
	delete(snapshot.Components, "visible")
	withoutPublic, err := snapshot.PublicView()
	if err != nil || withoutPublic.Components != nil {
		t.Fatalf("private-only state projected a map: %+v %v", withoutPublic, err)
	}
}

func TestSnapshotPublicViewRejectsInvalidSnapshot(t *testing.T) {
	base := Snapshot{ID: 42, Version: 5, ViewVersion: 3, Spec: Spec{Kind: "unit"}}
	for _, tc := range []struct {
		name   string
		mutate func(*Snapshot)
	}{
		{"zero_id", func(s *Snapshot) { s.ID = 0 }},
		{"zero_version", func(s *Snapshot) { s.Version = 0 }},
		{"zero_view_version", func(s *Snapshot) { s.ViewVersion = 0 }},
		{"future_view_version", func(s *Snapshot) { s.ViewVersion = s.Version + 1 }},
		{"invalid_kind", func(s *Snapshot) { s.Kind = "" }},
		{"invalid_position", func(s *Snapshot) { s.Position.X = math.NaN() }},
		{"invalid_velocity", func(s *Snapshot) { s.Velocity.Y = math.Inf(1) }},
		{"invalid_public_component", func(s *Snapshot) {
			s.Components = map[string]Component{"": {Public: true}}
		}},
		{"oversize_private_component", func(s *Snapshot) {
			s.Components = map[string]Component{"private": {Data: make([]byte, MaxComponentBytes+1)}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := base
			tc.mutate(&s)
			if got, err := s.PublicView(); !errors.Is(err, ErrInvalid) || !reflect.DeepEqual(got, View{}) {
				t.Fatalf("invalid snapshot projected %+v, error=%v", got, err)
			}
			if _, err := Restore(s); !errors.Is(err, ErrInvalid) {
				t.Fatalf("invalid snapshot restored: %v", err)
			}
		})
	}
}
