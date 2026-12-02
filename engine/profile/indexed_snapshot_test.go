package profile

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sync"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/spatial"
)

func TestIndexedSnapshotKeepsOldFrameAndMatchesDenseSpatialQueries(t *testing.T) {
	ctx := context.Background()
	row := func(id foundation.EntityID, x float64) entity.View {
		return entity.View{ID: id, Version: 1, Kind: "npc", Position: foundation.Vec2{X: x},
			Components: map[string][]byte{"name": []byte("original")}}
	}
	initial := []entity.View{row(1, 1), row(2, -1), row(3, 0), row(9, 2), row(11, -2)}
	base, err := NewIndexedSnapshot(ctx, initial)
	if err != nil {
		t.Fatal(err)
	}
	nextData := []entity.View{initial[0], initial[1], row(4, 0), row(9, 20), initial[4]}
	nextData[1].Components = map[string][]byte{"name": []byte("changed")}
	next, err := base.Update(ctx, nextData, []foundation.EntityID{2, 3, 4, 9})
	if err != nil || next.base != base.base || len(next.shadow) != 3 {
		t.Fatalf("delta did not retain the base tree for unchanged positions: %v", err)
	}
	dense, err := NewIndexedSnapshot(ctx, nextData)
	if err != nil {
		t.Fatal(err)
	}
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -3, Y: -3}, Max: foundation.Vec2{X: 3, Y: 3}}
	visit := func(s *IndexedSnapshot) []foundation.EntityID {
		var ids []foundation.EntityID
		s.Visit(bounds, func(p spatial.Point) bool { ids = append(ids, p.ID); return true })
		slices.Sort(ids)
		return ids
	}
	if got := visit(next); !slices.Equal(got, []foundation.EntityID{1, 2, 4, 11}) || !slices.Equal(got, visit(dense)) {
		t.Fatalf("shadow did not mask base positions: %v", got)
	}
	for _, limit := range []int{0, 1, 2, 4, 9} {
		for _, center := range []foundation.Vec2{{}, {X: 10}, {X: -1.5}} {
			accept := func(p spatial.Point, _ float64) bool { return p.ID != 11 }
			want, got := dense.Nearest(nil, center, 100, limit, accept), next.Nearest(nil, center, 100, limit, accept)
			if !slices.Equal(got, want) {
				t.Fatalf("KNN changed distance/ID tie ordering: %v vs %v", got, want)
			}
		}
	}
	calls := 0
	if next.Visit(bounds, func(spatial.Point) bool { calls++; return false }) || calls != 1 {
		t.Fatal("a stopped base visitor ran the overlay")
	}
	var wg sync.WaitGroup
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			owned, _ := next.View(2)
			owned.Components["name"][0] = 'X'
			old, _ := base.View(2)
			fresh, _ := next.View(2)
			if !reflect.DeepEqual(old, initial[1]) || string(fresh.Components["name"]) != "changed" ||
				!slices.Equal(visit(base), []foundation.EntityID{1, 2, 3, 9, 11}) {
				t.Error("old or new snapshot aliased a reader's components")
			}
		}()
	}
	wg.Wait()
	stop, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := next.Update(stop, nextData, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled update returned %v", err)
	}
}

func TestIndexedSnapshotBoundsOverlayAndReusesUnchangedGeometry(t *testing.T) {
	ctx := context.Background()
	initial := make([]entity.View, 140)
	for i := range initial {
		initial[i] = entity.View{ID: foundation.EntityID(i + 1), Version: 1, Position: foundation.Vec2{X: float64(i)}}
	}
	base, err := NewIndexedSnapshot(ctx, initial)
	if err != nil {
		t.Fatal(err)
	}
	updated := slices.Clone(initial)
	var dirty []foundation.EntityID
	for i := range 64 {
		updated[i].Position.Y = 1
		dirty = append(dirty, updated[i].ID)
	}
	nearCap, err := base.Update(ctx, updated, dirty)
	if err != nil || len(nearCap.shadow) != 64 || nearCap.base != base.base {
		t.Fatalf("valid bounded delta rebuilt too soon: %v", err)
	}
	components := slices.Clone(updated)
	components[0].Kind = "new"
	same, err := nearCap.Update(ctx, components, []foundation.EntityID{1})
	if err != nil || same.overlay != nearCap.overlay {
		t.Fatalf("component-only delta rebuilt geometry: %v", err)
	}
	changed := slices.Clone(components)
	changed[99].Position.Y = 2
	rebased, err := same.Update(ctx, changed, []foundation.EntityID{100})
	if err != nil || rebased.base == base.base || rebased.overlay != nil || rebased.Len() != len(initial) {
		t.Fatalf("overflow did not rebuild a complete ordered index: %v", err)
	}
}
