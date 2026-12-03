package spatial

import (
	"context"
	"errors"
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
)

func TestBoundedGridUsesSameGeometryAndStops(t *testing.T) {
	grid, err := NewGrid(1)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 100; i++ {
		if err := grid.Insert(foundation.EntityID(i), foundation.Vec2{X: float64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	a := foundation.Bounds{Min: foundation.Vec2{X: 25}, Max: foundation.Vec2{X: 28}}
	budget := 20
	var got []foundation.EntityID
	if err := grid.VisitBounds(context.Background(), a, &budget, func(id foundation.EntityID) { got = append(got, id) }); err != nil {
		t.Fatal(err)
	}
	want := grid.Query(nil, a)
	slices.Sort(want)
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	budget = 3
	calls := 0
	if err := grid.VisitBounds(context.Background(), a, &budget, func(foundation.EntityID) { calls++ }); !errors.Is(err, ErrQueryBudget) || calls >= len(want) {
		t.Fatalf("budget was not enforced: %v, %d callbacks", err, calls)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := grid.VisitBounds(ctx, a, &budget, func(foundation.EntityID) { t.Error("canceled visit") }); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled query: %v", err)
	}
}
