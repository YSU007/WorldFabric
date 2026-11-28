package balance_test

import (
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/balance"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
)

func box(x0, y0, x1, y1 float64) foundation.Bounds {
	return foundation.Bounds{Min: foundation.Vec2{X: x0, Y: y0}, Max: foundation.Vec2{X: x1, Y: y1}}
}

func fixed(t *testing.T, world foundation.Bounds, cells ...partition.Cell) *partition.Fixed {
	t.Helper()
	f, err := partition.NewFixed(world, cells)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func sample(x, y, cost float64) balance.Sample {
	return balance.Sample{Position: foundation.Vec2{X: x, Y: y}, Cost: cost}
}

func testPolicy() balance.Policy {
	return balance.Policy{
		MinSize: 2, MaxCells: 8, Cooldown: 5 * time.Second, High: 10, Low: 3, Hysteresis: 0.5,
		Weights: balance.Weights{TickMS: 1, LagMS: 2, Migration: 0.5, Locality: 0.25, Zone: 2},
	}
}

func TestPlanSplitUsesMeasuredLagHistogramAndLocality(t *testing.T) {
	world := box(0, 0, 40, 24)
	layout := fixed(t, world, partition.Cell{ID: "hot", Bounds: world})
	loads := []balance.Load{
		{Cell: "hot", Zone: "local", TickDuration: 7 * time.Millisecond, TickLag: 4 * time.Millisecond,
			Histogram: []balance.Sample{sample(2, 8, 50), sample(4, 8, 50)}, MigrationCost: 1},
		{Cell: "a-spare", Zone: "other"},
		{Cell: "z-spare", Zone: "local"},
	}
	now := time.Unix(100, 0)
	spare := []foundation.CellID{"z-spare", "a-spare"}
	p := testPolicy()
	proposal, ok, err := p.Plan(layout, loads, spare, now)
	if err != nil || !ok || proposal.Kind != balance.Split || proposal.Cell != "hot" ||
		proposal.Other != "z-spare" || proposal.Axis != partition.AxisX || !(2 < proposal.At && proposal.At <= 4) {
		t.Fatalf("proposal = %+v, %v, %v", proposal, ok, err)
	}
	cells, err := partition.Split(layout, proposal.Cell, proposal.Other, proposal.Axis, proposal.At)
	if err != nil {
		t.Fatal(err)
	}
	updated := fixed(t, world, cells...)
	if id, _ := updated.Locate(foundation.Vec2{X: 4, Y: 8}); id != proposal.Other {
		t.Fatalf("right histogram bin did not move to %q: %q", proposal.Other, id)
	}

	loads[0].MigrationCost = 1_000
	if plan, ok, err := p.Plan(layout, loads, spare, now); ok || err != nil {
		t.Fatalf("costly move accepted: %+v, %v, %v", plan, ok, err)
	}
}

func TestPlanSplitGuards(t *testing.T) {
	world := box(0, 0, 37, 24)
	layout := fixed(t, world, partition.Cell{ID: "hot", Bounds: world})
	idle := []foundation.CellID{"spare"}
	now := time.Unix(100, 0)
	for _, tc := range []struct {
		name   string
		mutate func(*balance.Policy, *balance.Load)
	}{
		{name: "cooldown", mutate: func(_ *balance.Policy, l *balance.Load) { l.LastChanged = now.Add(-time.Second) }},
		{name: "minimum size", mutate: func(p *balance.Policy, _ *balance.Load) { p.MinSize = 80 }},
		{name: "maximum cells", mutate: func(p *balance.Policy, _ *balance.Load) { p.MaxCells = 1 }},
		{name: "indivisible hotspot", mutate: func(_ *balance.Policy, l *balance.Load) {
			l.Histogram = []balance.Sample{sample(2, 2, 1), sample(2, 2, 2)}
		}},
		{name: "below pressure", mutate: func(_ *balance.Policy, l *balance.Load) { l.TickDuration = 2 * time.Millisecond }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := testPolicy()
			load := balance.Load{Cell: "hot", TickDuration: 20 * time.Millisecond}
			tc.mutate(&p, &load)
			if plan, ok, err := p.Plan(layout, []balance.Load{load}, idle, now); ok || err != nil {
				t.Fatalf("guard did not suppress proposal: %+v, %v, %v", plan, ok, err)
			}
		})
	}

	p := testPolicy()
	p.MinSize, p.ChunkSize = 5, 5
	loads := []balance.Load{{Cell: "hot", TickDuration: 20 * time.Millisecond}}
	proposal, ok, err := p.Plan(layout, loads, idle, now)
	if err != nil || !ok || proposal.Kind != balance.Split || proposal.Axis != partition.AxisX || math.Mod(proposal.At, p.ChunkSize) != 0 {
		t.Fatalf("chunk aligned split = %+v, %v, %v", proposal, ok, err)
	}
}

func TestPlanWithSplitTargetsScoresAllStandbysForOneCell(t *testing.T) {
	world := box(0, 0, 40, 24)
	layout := fixed(t, world, partition.Cell{ID: "source", Bounds: world})
	now := time.Unix(100, 0)
	p := testPolicy()
	loads := []balance.Load{{Cell: "source", Zone: "north", TickDuration: 20 * time.Millisecond}}
	targets := []balance.SplitTarget{
		{Cell: "spare", Node: "z-north", Zone: "north"},
		{Cell: "spare", Node: "a-south", Zone: "south"},
		{Cell: "spare", Node: "b-north", Zone: "north"},
	}
	check := func(node foundation.NodeID, score float64) {
		t.Helper()
		before := slices.Clone(targets)
		plan, ok, err := p.PlanWithSplitTargets(layout, loads, targets, now)
		if err != nil || !ok || plan.Kind != balance.Split || plan.Cell != "source" || plan.Other != "spare" ||
			plan.Target.Node != node || plan.Target.Cell != "spare" || plan.Axis != partition.AxisX || plan.At != 20 || plan.Score != score {
			t.Fatalf("split = %+v, %t, %v, want %s with score %v", plan, ok, err, node, score)
		}
		if !slices.Equal(targets, before) {
			t.Fatal("planning reordered the caller's targets")
		}
	}
	check("b-north", 10)
	slices.Reverse(targets)
	check("b-north", 10)
	loads[0].Zone = "south"
	check("a-south", 10)
	loads[0].Zone = ""
	check("a-south", 10)
	loads[0].Zone = "north"
	targets[0].LastChanged, targets[2].LastChanged = now, now
	check("a-south", 9)
	if _, ok, err := p.PlanWithSplitTargets(layout, loads, []balance.SplitTarget{targets[0], targets[0]}, now); ok || !errors.Is(err, balance.ErrInvalid) {
		t.Fatalf("duplicate worker target accepted: %t, %v", ok, err)
	}
}

func TestMeasuredSplitTargetsRetainMeasuredAndMergeAlternatives(t *testing.T) {
	layout := fixed(t, box(0, 0, 160, 24),
		partition.Cell{ID: "unmeasured", Bounds: box(0, 0, 40, 24)},
		partition.Cell{ID: "measured", Bounds: box(40, 0, 80, 24)},
		partition.Cell{ID: "cold-a", Bounds: box(80, 0, 120, 24)},
		partition.Cell{ID: "cold-b", Bounds: box(120, 0, 160, 24)},
	)
	p := testPolicy()
	loads := []balance.Load{
		{Cell: "unmeasured", TickDuration: 100 * time.Millisecond},
		{Cell: "measured", TickDuration: 20 * time.Millisecond, Histogram: []balance.Sample{sample(45, 8, 1), sample(75, 8, 1)}},
		{Cell: "cold-a", TickDuration: time.Millisecond},
		{Cell: "cold-b", TickDuration: time.Millisecond},
	}
	targets := []balance.SplitTarget{{Cell: "idle", Node: "candidate"}}
	now := time.Unix(100, 0)
	if plan, ok, err := p.PlanWithSplitTargets(layout, loads, targets, now); err != nil || !ok ||
		plan.Kind != balance.Split || plan.Cell != "unmeasured" {
		t.Fatalf("legacy plan = %+v, %t, %v", plan, ok, err)
	}
	if plan, ok, err := p.PlanWithMeasuredSplitTargets(layout, loads, targets, "", now); err != nil || !ok ||
		plan.Kind != balance.Split || plan.Cell != "measured" {
		t.Fatalf("measured plan = %+v, %t, %v", plan, ok, err)
	}
	loads[1].Histogram[0].Cost, loads[1].Histogram[1].Cost = 0, 0
	if plan, ok, err := p.PlanWithMeasuredSplitTargets(layout, loads, targets, "", now); err != nil || !ok ||
		plan.Kind != balance.Merge || plan.Cell != "cold-a" || plan.Other != "cold-b" {
		t.Fatalf("measured planner with no viable split returned %+v, %t, %v", plan, ok, err)
	}
}

func TestMeasuredMergeKeepsProtectedCellAndScoresActualDirection(t *testing.T) {
	layout := fixed(t, box(0, 0, 100, 20),
		partition.Cell{ID: "expensive", Bounds: box(0, 0, 20, 20)},
		partition.Cell{ID: "leader", Bounds: box(20, 0, 40, 20)},
		partition.Cell{ID: "hot", Bounds: box(40, 0, 60, 20)},
		partition.Cell{ID: "other-a", Bounds: box(60, 0, 80, 20)},
		partition.Cell{ID: "other-b", Bounds: box(80, 0, 100, 20)},
	)
	loads := []balance.Load{
		{Cell: "expensive", TickDuration: time.Millisecond, MigrationCost: 100},
		{Cell: "leader", TickDuration: time.Millisecond},
		{Cell: "hot", TickDuration: 20 * time.Millisecond},
		{Cell: "other-a", TickDuration: 2 * time.Millisecond},
		{Cell: "other-b", TickDuration: 2 * time.Millisecond},
	}
	p := testPolicy()
	now := time.Unix(100, 0)
	check := func(protected, keep, remove foundation.CellID) {
		t.Helper()
		plan, ok, err := p.PlanWithMeasuredSplitTargets(layout, loads, nil, protected, now)
		if err != nil || !ok || plan.Kind != balance.Merge || plan.Cell != keep || plan.Other != remove {
			t.Fatalf("protected %q: plan=%+v found=%t error=%v, want keep=%q remove=%q", protected, plan, ok, err, keep, remove)
		}
	}
	check("", "expensive", "leader")
	check("leader", "other-a", "other-b")
	loads[0].MigrationCost = 0
	check("leader", "leader", "expensive")
}

func TestPlanMergeChoosesLowerMigrationCostAndObservesHysteresis(t *testing.T) {
	world := box(0, 0, 40, 20)
	left := partition.Cell{ID: "large", Bounds: box(0, 0, 20, 20)}
	right := partition.Cell{ID: "small", Bounds: box(20, 0, 40, 20)}
	layout := fixed(t, world, left, right)
	loads := []balance.Load{
		{Cell: "small", Zone: "x", TickDuration: time.Millisecond, MigrationCost: 2,
			NeighborTraffic: map[foundation.CellID]float64{"large": 2}},
		{Cell: "large", Zone: "x", TickDuration: time.Millisecond, MigrationCost: 10,
			NeighborTraffic: map[foundation.CellID]float64{"small": 2}},
	}
	p := testPolicy()
	now := time.Unix(100, 0)
	plan, ok, err := p.Plan(layout, loads, nil, now)
	if err != nil || !ok || plan.Kind != balance.Merge || plan.Cell != "large" || plan.Other != "small" {
		t.Fatalf("merge proposal = %+v, %v, %v", plan, ok, err)
	}
	if _, err := partition.Merge(layout, plan.Cell, plan.Other); err != nil {
		t.Fatal(err)
	}
	placement, ok, err := p.PlanWithSplitTargets(layout, loads, []balance.SplitTarget{
		{Cell: "spare", Node: "a-south", Zone: "south"}, {Cell: "spare", Node: "b-north", Zone: "north"},
	}, now)
	if err != nil || !ok || placement.Plan != plan || placement.Target != (balance.SplitTarget{}) {
		t.Fatalf("standby alternatives changed Merge: %+v, %t, %v", placement, ok, err)
	}
	p.High, p.Low, p.Hysteresis = 4, 3, 0.5
	loads[0].TickDuration, loads[1].TickDuration = 2*time.Millisecond, 2*time.Millisecond
	if plan, ok, err := p.Plan(layout, loads, nil, now); ok || err != nil {
		t.Fatalf("merge risks an immediate split: %+v, %v, %v", plan, ok, err)
	}
}

func TestPolicyRejectsMalformedMetrics(t *testing.T) {
	world := box(0, 0, 40, 40)
	layout := fixed(t, world, partition.Cell{ID: "parent", Bounds: world})
	now := time.Unix(100, 0)
	p := testPolicy()
	for _, bad := range []balance.Load{
		{Cell: "parent", TickDuration: -time.Millisecond},
		{Cell: "parent", CPU: math.NaN()},
		{Cell: "parent", MigrationCost: math.Inf(1)},
		{Cell: "parent", Histogram: []balance.Sample{sample(42, 20, 2)}},
		{Cell: "parent", NeighborTraffic: map[foundation.CellID]float64{"neighbor": -1}},
	} {
		if _, ok, err := p.Plan(layout, []balance.Load{bad}, nil, now); ok || !errors.Is(err, balance.ErrInvalid) {
			t.Fatalf("invalid measurement accepted %+v, err %v", bad, err)
		}
	}
	if _, ok, err := p.Plan(layout, nil, []foundation.CellID{"a", "a"}, now); ok || !errors.Is(err, balance.ErrInvalid) {
		t.Fatalf("duplicate idle ID accepted: %v", err)
	}
	p.Hysteresis = p.High - p.Low
	if err := p.Validate(); !errors.Is(err, balance.ErrInvalid) {
		t.Fatalf("invalid hysteresis accepted: %v", err)
	}
}
