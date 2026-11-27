package movement

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
)

func TestNavigatorValidatesClearanceEndpointsAndBudget(t *testing.T) {
	for _, margin := range []float64{0, -1, math.NaN(), math.Inf(1)} {
		if _, err := NewNavigator(barrierTestWorld, nil, margin); !errors.Is(err, ErrNavigation) {
			t.Fatalf("invalid clearance %g accepted: %v", margin, err)
		}
	}
	if _, err := NewNavigator(box(0, 0, 0, 2), nil, 1); !errors.Is(err, ErrNavigation) {
		t.Fatalf("collapsed bounds accepted: %v", err)
	}
	if _, err := NewNavigator(barrierTestWorld, []foundation.Bounds{box(1, 1, 11, 2)}, 1); !errors.Is(err, ErrBarriers) {
		t.Fatalf("out-of-world obstacle accepted: %v", err)
	}
	blockers := make([]foundation.Bounds, MaxNavigationBarriers+1)
	for i := range blockers {
		blockers[i] = box(-2, -2, 2, 2)
	}
	if _, err := NewNavigator(barrierTestWorld, blockers[:MaxNavigationBarriers], 1); err != nil {
		t.Fatalf("maximum supplied obstacle count rejected: %v", err)
	}
	if _, err := NewNavigator(barrierTestWorld, blockers, 1); !errors.Is(err, ErrNavigation) {
		t.Fatalf("over-budget input accepted: %v", err)
	}
	nav, err := NewNavigator(barrierTestWorld, nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	start := foundation.Vec2{X: -1}
	for _, end := range []foundation.Vec2{start, barrierTestWorld.Max, {X: math.NaN()}, {Y: math.Inf(1)}} {
		if path, err := nav.Route(ctx, start, end); path != nil || !errors.Is(err, ErrNavigation) {
			t.Fatalf("invalid endpoint %v gave %v, %v", end, path, err)
		}
	}
	if _, err := nav.Route(ctx, foundation.Vec2{X: -11}, start); !errors.Is(err, ErrNavigation) {
		t.Fatalf("out-of-world start accepted: %v", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if result, err := nav.Route(canceled, start, foundation.Vec2{}); result != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled query gave %v, %v", result, err)
	}
}

func TestNavigatorDirectAndClosedBarrierRules(t *testing.T) {
	ctx := context.Background()
	obstacle := box(-1, -1, 1, 1)
	nav, err := NewNavigator(barrierTestWorld, []foundation.Bounds{obstacle}, 0.25)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		from, to foundation.Vec2
	}{
		{foundation.Vec2{X: -4, Y: 2}, foundation.Vec2{X: 4, Y: 2}},
		{foundation.Vec2{X: -1}, foundation.Vec2{X: -4}},
		{foundation.Vec2{X: barrierTestWorld.Min.X, Y: 2}, barrierTestWorld.Min},
	} {
		got, err := nav.Route(ctx, test.from, test.to)
		if err != nil || !slices.Equal(got, []foundation.Vec2{test.to}) {
			t.Fatalf("clear path from %v to %v = %v, %v", test.from, test.to, got, err)
		}
	}
	for _, goal := range []foundation.Vec2{{}, {X: -1}, {X: -1, Y: 1}} {
		if got, err := nav.Route(ctx, foundation.Vec2{X: -4}, goal); len(got) != 0 || !errors.Is(err, ErrNoRoute) {
			t.Fatalf("closed barrier destination accepted: %v, %v", got, err)
		}
	}
	if got, err := nav.Route(ctx, foundation.Vec2{}, foundation.Vec2{X: 5}); len(got) != 0 || !errors.Is(err, ErrNoRoute) {
		t.Fatalf("penetrating route could escape without a valid leg: %v, %v", got, err)
	}
}

func TestNavigatorDetoursOverlapAndTheOwnedWorldEdge(t *testing.T) {
	bounds := box(0, 0, 10, 10)
	for _, test := range []struct {
		name           string
		blockers       []foundation.Bounds
		from, to       foundation.Vec2
		unreachable    bool
		clearLowerEdge bool
	}{
		{
			name: "one obstacle", blockers: []foundation.Bounds{box(4, 4, 6, 6)},
			from: foundation.Vec2{X: 2, Y: 5}, to: foundation.Vec2{X: 8, Y: 5},
		},
		{
			name: "overlapping rectangles", blockers: []foundation.Bounds{box(3, 2, 6, 6), box(5, 4, 8, 8)},
			from: foundation.Vec2{X: 1, Y: 5}, to: foundation.Vec2{X: 9, Y: 5},
		},
		{
			name: "obstacle touching minimum world edge", blockers: []foundation.Bounds{box(4, 0, 6, 8)},
			from: foundation.Vec2{X: 2, Y: 3}, to: foundation.Vec2{X: 8, Y: 3}, clearLowerEdge: true,
		},
		{
			name: "closed wall divides world", blockers: []foundation.Bounds{box(4, 0, 6, 10)},
			from: foundation.Vec2{X: 2, Y: 3}, to: foundation.Vec2{X: 8, Y: 3}, unreachable: true,
		},
		{
			name: "touching obstacles divide world", blockers: []foundation.Bounds{box(4, 0, 6, 5), box(4, 5, 6, 10)},
			from: foundation.Vec2{X: 2, Y: 3}, to: foundation.Vec2{X: 8, Y: 3}, unreachable: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			nav, err := NewNavigator(bounds, test.blockers, 0.25)
			if err != nil {
				t.Fatal(err)
			}
			if !nav.barriers.Blocks(test.from, test.to) {
				t.Fatal("fixture direct route is unobstructed")
			}
			path, err := nav.Route(context.Background(), test.from, test.to)
			if test.unreachable {
				if len(path) != 0 || !errors.Is(err, ErrNoRoute) {
					t.Fatalf("disconnected route = %v, %v", path, err)
				}
				return
			}
			if err != nil || len(path) <= 1 || path[len(path)-1] != test.to {
				t.Fatalf("missing detour = %v, %v", path, err)
			}
			assertNavigableLegs(t, nav, test.from, path)
			if test.clearLowerEdge {
				maxY := test.from.Y
				for _, waypoint := range path {
					maxY = max(maxY, waypoint.Y)
				}
				if maxY <= test.blockers[0].Max.Y {
					t.Fatalf("route did not go above the edge obstacle: %v", path)
				}
			}
		})
	}
}

func TestNavigatorCanonicalConcurrentResultsAndIndependentOutput(t *testing.T) {
	ctx := context.Background()
	one, two := box(-2, -2, 2, 2), box(-5, 7, 5, 8)
	input := []foundation.Bounds{one, two, one}
	a, err := NewNavigator(barrierTestWorld, input, 0.25)
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewNavigator(barrierTestWorld, []foundation.Bounds{two, one}, 0.25)
	if err != nil {
		t.Fatal(err)
	}
	input[0] = barrierTestWorld
	from, to := foundation.Vec2{X: -6}, foundation.Vec2{X: 6}
	want, err := a.Route(ctx, from, to)
	if err != nil || len(want) < 2 || want[0].Y >= one.Min.Y {
		t.Fatalf("symmetric detour did not take the canonical lower path: %v, %v", want, err)
	}
	assertNavigableLegs(t, a, from, want)
	for range 8 {
		t.Run("same route across reordered inputs", func(t *testing.T) {
			t.Parallel()
			for _, nav := range []*Navigator{a, b} {
				got, err := nav.Route(ctx, from, to)
				if err != nil || !slices.Equal(got, want) {
					t.Fatalf("route %v changed from %v: %v", got, want, err)
				}
				got[0] = foundation.Vec2{}
			}
		})
	}
}

func TestNavigatorVeryLargeCoordinatesDoNotOverflowRouteCosts(t *testing.T) {
	const extent = math.MaxFloat64
	bounds := box(-extent, -extent, extent, extent)
	obstacle := box(-extent/2, -extent/2, extent/2, extent/2)
	nav, err := NewNavigator(bounds, []foundation.Bounds{obstacle}, extent/32)
	if err != nil {
		t.Fatal(err)
	}
	from, to := foundation.Vec2{X: -extent}, foundation.Vec2{X: math.Nextafter(extent, 0)}
	path, err := nav.Route(context.Background(), from, to)
	if err != nil || len(path) <= 1 || path[len(path)-1] != to {
		t.Fatalf("route required overflowing raw coordinates: %v, %v", path, err)
	}
	assertNavigableLegs(t, nav, from, path)
}

func assertNavigableLegs(t *testing.T, nav *Navigator, start foundation.Vec2, path []foundation.Vec2) {
	t.Helper()
	for _, point := range path {
		if point == start || !nav.bounds.Owns(point) || nav.barriers.Blocks(start, point) {
			t.Fatalf("invalid route leg from %v to %v within %v", start, point, path)
		}
		start = point
	}
}
