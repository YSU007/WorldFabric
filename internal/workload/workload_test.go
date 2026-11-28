package workload

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/protocol/mesh"
)

func baseConfig() Config {
	return Config{Scenario: "mmo", Entities: 40, Observers: 4, Movers: 5, Samples: 4, Seed: 42}
}

func TestConfigAndTileCoverage(t *testing.T) {
	c := baseConfig()
	for _, count := range []int{1, 2, 4, 8} {
		c.Cells = count
		p, err := c.prepare()
		if err != nil || p.mode != simulation.FixedTick || p.tick != 50*time.Millisecond || p.Size != 256 {
			t.Fatalf("defaults: %+v %v", p, err)
		}
		layout, err := partition.NewFixed(p.bounds, p.cells)
		if err != nil || len(layout.Cells()) != count {
			t.Fatalf("invalid layout: %v", err)
		}
		for _, cell := range layout.Cells() {
			if id, ok := layout.Locate(center(cell.Bounds)); !ok || id != cell.ID {
				t.Fatalf("center belongs to %s instead of %s", id, cell.ID)
			}
		}
	}
	c.Scenario = "slg"
	p, err := c.prepare()
	if err != nil || p.mode != simulation.EventDriven || p.Size != 4096 || p.Distribution != "pan" {
		t.Fatalf("SLG defaults: %+v %v", p, err)
	}
	p, err = (Config{Scenario: "mmo", Entities: 1_000_000, Observers: 10_000, Movers: 10_000, Samples: 4, Cells: 8, TickHz: 30}).prepare()
	if err != nil || p.rounds != 4 {
		t.Fatalf("MMO target size: %+v %v", p, err)
	}
	p, err = (Config{Scenario: "slg", Entities: 110_000, Observers: 5_000, Movers: 10_000, Samples: 4, Cells: 8}).prepare()
	if err != nil || p.rounds != 4 {
		t.Fatalf("SLG target size: %+v %v", p, err)
	}
}

func TestConfigRejectsInconsistentRequests(t *testing.T) {
	for _, test := range []struct {
		name string
		edit func(*Config)
	}{
		{"profile", func(c *Config) { c.Scenario = "other" }},
		{"distribution", func(c *Config) { c.Distribution = "pan" }},
		{"players", func(c *Config) { c.Observers = c.Entities + 1 }},
		{"movers", func(c *Config) { c.Movers = c.Entities + 1 }},
		{"parallelism negative", func(c *Config) { c.Parallelism = -1 }},
		{"parallelism over limit", func(c *Config) { c.Parallelism = maxParallelism + 1 }},
		{"SLG parallelism", func(c *Config) { c.Scenario, c.Parallelism = "slg", 2 }},
		{"local tile count", func(c *Config) { c.Cells = 3 }},
		{"time modes", func(c *Config) { c.Duration = time.Second }},
		{"round interval negative", func(c *Config) { c.RoundInterval = -time.Nanosecond }},
		{"round interval over limit", func(c *Config) { c.RoundInterval = time.Hour + time.Nanosecond }},
		{"non-finite geometry", func(c *Config) { c.Size = math.NaN() }},
		{"mesh arguments", func(c *Config) { c.Worlds = []string{"http://127.0.0.1:8080"} }},
		{"measurement cap", func(c *Config) { c.Observers, c.Movers, c.Entities, c.Samples = 10000, 10000, 10000, 10000 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := baseConfig()
			test.edit(&c)
			if _, err := c.prepare(); err == nil {
				t.Fatal("invalid workload accepted")
			}
		})
	}
}

func TestMeshConfigNormalizesIngressWithoutLosingInput(t *testing.T) {
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -8, Y: -8}, Max: foundation.Vec2{X: 8, Y: 8}}
	meshConfig := mesh.Config{
		World: "fixture", Space: "arena", Bounds: bounds, Assignments: []mesh.Assignment{
			{Node: "one", Cell: "main", Bounds: bounds},
		}, Secret: "fixture-secret", ClientToken: "fixture-client", ChunkSize: 4, IndexSize: 2,
		TickInterval: 100 * time.Millisecond, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
	}
	path := filepath.Join(t.TempDir(), "mesh.json")
	data, err := json.Marshal(meshConfig)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	c := baseConfig()
	c.MeshPath, c.Worlds = path, []string{" https://worker-a.internal/ ", "http://worker-b.internal"}
	c.RoundInterval = 250 * time.Millisecond
	prepared, err := c.prepare()
	if err != nil || prepared.tick != meshConfig.TickInterval || prepared.roundInterval != c.RoundInterval || prepared.bounds != bounds ||
		!slices.Equal(prepared.Worlds, []string{"https://worker-a.internal", "http://worker-b.internal"}) {
		t.Fatalf("mesh config %+v: %v", prepared, err)
	}
	if c.Worlds[0] != " https://worker-a.internal/ " {
		t.Fatal("normalization changed caller data")
	}
	c.Worlds[1] = "https://worker-a.internal"
	if _, err := c.prepare(); err == nil {
		t.Fatal("duplicate ingress is valid")
	}
	c.TickHz, c.Worlds[1] = 20, "https://worker-b.internal"
	if _, err := c.prepare(); err == nil {
		t.Fatal("tick mismatch is valid")
	}
}

func TestMMOWorkloadCrossesAuthorityAndObserves(t *testing.T) {
	c := baseConfig()
	c.Distribution, c.Cells = "cross", 8
	for attempt := range 2 {
		r, err := Run(context.Background(), c)
		if err != nil || r.RoundsCompleted != c.Samples || r.Spawned != c.Entities || r.WorldNodes != 1 || r.Cells != 8 || r.Paced || r.Parallelism != 1 {
			t.Fatalf("attempt %d incomplete: %+v %v", attempt, r, err)
		}
		if r.WorkloadStartedUnixNS < r.WallStarted.UnixNano() || r.WorkloadEndedUnixNS-r.WorkloadStartedUnixNS != r.Workload.ElapsedNS {
			t.Fatalf("workload window and elapsed time disagree: %+v", r)
		}
		checkOperations(t, r, map[string]uint64{"input": 20, "observe": 16, "profile_tick": 4})
		if r.MoverOwnershipTransitions == nil || *r.MoverOwnershipTransitions != 20 || r.VisibleItems == 0 {
			t.Fatalf("crossing or observation inactive: %+v", r)
		}
		if r.MoverGhostReplicas == nil || *r.MoverGhostReplicas == 0 {
			t.Fatalf("no automatic ghost replication observed: %+v", r)
		}
	}
}

func TestSLGWorkloadCompletesBatchAndExercisesBattleAndLOD(t *testing.T) {
	c := baseConfig()
	c.Scenario, c.Distribution, c.Cells = "slg", "arrivals", 2
	r, err := Run(context.Background(), c)
	if err != nil || r.Arrivals != 20 || r.MarchesPending != 0 {
		t.Fatalf("batch arrival failed: %+v %v", r, err)
	}
	checkOperations(t, r, map[string]uint64{"march": 20, "arrival_poll": 20, "camera_lod0": 16, "event_advance": 4})
	c.Distribution = "war"
	r, err = Run(context.Background(), c)
	if err != nil || r.VisibleItems == 0 {
		t.Fatalf("war failed: %+v %v", r, err)
	}
	checkOperations(t, r, map[string]uint64{"battle": 8, "camera_lod0": 6, "camera_lod1": 5, "camera_lod2": 5})
}

func TestBatchAOIDeliversEquivalentWorkload(t *testing.T) {
	for _, scenario := range []string{"mmo", "slg"} {
		t.Run(scenario, func(t *testing.T) {
			config := baseConfig()
			config.Scenario, config.Cells = scenario, 4
			capture := "camera_snapshot"
			if scenario == "mmo" {
				config.Distribution, config.AOILimit = "hotspot", 8
				capture = "observation_frame"
			}
			direct, err := Run(context.Background(), config)
			if err != nil {
				t.Fatal(err)
			}
			config.BatchAOI = true
			batched, err := Run(context.Background(), config)
			if err != nil {
				t.Fatal(err)
			}
			checkOperations(t, batched, map[string]uint64{capture: uint64(config.Samples)})
			if !batched.BatchAOI || batched.AOILimit != config.AOILimit ||
				batched.RoundsCompleted != direct.RoundsCompleted ||
				batched.VisibleItems != direct.VisibleItems || batched.Arrivals != direct.Arrivals {
				t.Fatalf("batch changed workload results: direct=%+v batch=%+v", direct, batched)
			}
		})
	}
}

func checkOperations(t *testing.T, r Report, counts map[string]uint64) {
	t.Helper()
	for name, count := range counts {
		op, ok := r.Workload.Operations[name]
		if !ok || op.Attempts != count || op.Errors != 0 ||
			op.LatencyNS.P50 > op.LatencyNS.P95 || op.LatencyNS.P95 > op.LatencyNS.P99 ||
			op.LatencyNS.P99 > op.LatencyNS.P999 || op.LatencyNS.P999 > op.LatencyNS.Max {
			t.Fatalf("%s expected %d successful operations, outcome %+v", name, count, op)
		}
	}
}

func TestExactNearestRanks(t *testing.T) {
	for _, length := range []int{1, 2, 9, 100, 101, 1000, 1001, 2003} {
		values := make([]int64, length)
		for i := range values {
			values[i] = int64((i * 911) % 1009)
		}
		slices.Sort(values)
		report := percentiles(values)
		cases := []struct {
			percent int
			value   int64
		}{{500, report.P50}, {950, report.P95}, {990, report.P99}, {999, report.P999}}
		for _, c := range cases {
			// Independent reference walks the empirical distribution from
			// the first sample through the cumulative occurrence threshold.
			for i, value := range values {
				if (i+1)*1000 >= length*c.percent {
					if c.value != value {
						t.Fatalf("length=%d percentile=%d got=%d want=%d", length, c.percent, c.value, value)
					}
					break
				}
			}
		}
	}
}

func TestHorizontalSharedBoundary(t *testing.T) {
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -10, Y: -8}, Max: foundation.Vec2{X: 10, Y: 8}}
	cells := []partition.Cell{
		{ID: "north", Bounds: foundation.Bounds{Min: foundation.Vec2{X: -10, Y: 2}, Max: bounds.Max}},
		{ID: "south", Bounds: foundation.Bounds{Min: bounds.Min, Max: foundation.Vec2{X: 10, Y: 2}}},
	}
	point, alongX, span := crossing(bounds, cells)
	if point != (foundation.Vec2{Y: 2}) || alongX || span != 20 {
		t.Fatalf("shared edge was not found: %v %v %v", point, alongX, span)
	}
}

func TestAllCrossingsSelectNodeBoundariesAndSortCells(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 64, Y: 64}}
	cells := localCells(bounds, 4)
	owners := map[foundation.CellID]foundation.NodeID{
		"cell-0": "one", "cell-1": "one", "cell-2": "two", "cell-3": "three",
	}
	east := crossingEdge{center: foundation.Vec2{X: 32, Y: 16}, alongX: true, span: 32, depth: 32}
	northwest := crossingEdge{center: foundation.Vec2{X: 16, Y: 32}, span: 32, depth: 32}
	northeast := crossingEdge{center: foundation.Vec2{X: 48, Y: 32}, span: 32, depth: 32}
	north := crossingEdge{center: foundation.Vec2{X: 32, Y: 48}, alongX: true, span: 32, depth: 32}
	wantRemote := []crossingEdge{northwest, northeast, north}
	if got := allCrossings(cells, owners); !slices.Equal(got, wantRemote) {
		t.Fatalf("remote shared edges = %+v, want %+v", got, wantRemote)
	}
	slices.Reverse(cells)
	if got := allCrossings(cells, owners); !slices.Equal(got, wantRemote) {
		t.Fatalf("reversing input order changed shared edges: %+v", got)
	}
	for cell := range owners {
		owners[cell] = "one"
	}
	wantLocal := []crossingEdge{east, northwest, northeast, north}
	if got := allCrossings(cells, owners); !slices.Equal(got, wantLocal) {
		t.Fatalf("single Worker shared edges = %+v, want %+v", got, wantLocal)
	}
}

func TestMMOCrossAllDistributesMoversAndObservers(t *testing.T) {
	c := baseConfig()
	c.Distribution, c.Cells = "cross-all", 4
	c.Observers, c.Movers = 12, 8
	ctx := context.Background()
	s := seededMMO(t, ctx, c)
	before := []foundation.CellID{"cell-0", "cell-0", "cell-1", "cell-2"}
	after := []foundation.CellID{"cell-1", "cell-2", "cell-3", "cell-3"}
	for i, player := range s.players {
		authority, ok := s.space.Owner(player)
		if want := before[i%len(before)]; !ok || authority.Cell != want || authority.Epoch != 1 {
			t.Fatalf("seed player %d: authority=%+v want cell %s", i, authority, want)
		}
	}
	s.step(ctx, 0)
	if s.work.first != nil {
		t.Fatal(s.work.first)
	}
	for i, player := range s.players {
		want, epoch := before[i%len(before)], foundation.Epoch(1)
		if i < len(s.moverIDs) {
			want, epoch = after[i%len(after)], 2
		}
		authority, ok := s.space.Owner(player)
		if !ok || authority.Cell != want || authority.Epoch != epoch {
			t.Fatalf("step player %d: authority=%+v want cell=%s epoch=%d", i, authority, want, epoch)
		}
		if s.observers[i] == nil {
			t.Fatalf("player %d did not observe", i)
		}
	}
}

func TestMMOBalancedCrossingAlternatesEachSharedEdge(t *testing.T) {
	c := baseConfig()
	c.Distribution, c.Cells, c.BalancedCrossing = "cross-all", 4, true
	c.Observers, c.Movers = 12, 8
	ctx := context.Background()
	s := seededMMO(t, ctx, c)

	first := []foundation.CellID{"cell-0", "cell-0", "cell-1", "cell-2"}
	second := []foundation.CellID{"cell-1", "cell-2", "cell-3", "cell-3"}
	for phase := range 3 {
		if phase != 0 {
			s.step(ctx, phase-1)
			if s.work.first != nil {
				t.Fatal(s.work.first)
			}
		}
		for i, player := range s.players {
			edge := i % len(first)
			from, to := first[edge], second[edge]
			if (i/len(first))%2 != 0 {
				from, to = to, from
			}
			want, epoch := from, foundation.Epoch(1)
			if i < c.Movers {
				epoch += foundation.Epoch(phase)
				if phase%2 != 0 {
					want = to
				}
			}
			got, ok := s.space.Owner(player)
			if !ok || got.Cell != want || got.Epoch != epoch {
				t.Fatalf("phase %d player %d: authority=%+v want cell=%s epoch=%d", phase, i, got, want, epoch)
			}
		}
	}
}

func TestMMOBalancedCrossingRejectsSingleCell(t *testing.T) {
	c := baseConfig()
	c.Distribution, c.Cells, c.BalancedCrossing = "cross-all", 1, true
	report, err := Run(context.Background(), c)
	if err == nil || err.Error() != "balanced-crossing requires at least one shared Cell edge" || report.Spawned != 0 {
		t.Fatalf("single Cell balanced crossing: spawned=%d error=%v", report.Spawned, err)
	}
}

func TestMMOCrossAllSingleCell(t *testing.T) {
	c := baseConfig()
	c.Distribution, c.Cells = "cross-all", 1
	ctx := context.Background()
	s := seededMMO(t, ctx, c)
	s.step(ctx, 0)
	if s.work.first != nil {
		t.Fatal(s.work.first)
	}
	for _, player := range s.moverIDs {
		snapshot, ok := s.space.Snapshot(player)
		authority, owned := s.space.Owner(player)
		if !ok || snapshot.Position.X <= 0 || !owned || authority.Cell != "cell-0" || authority.Epoch != 1 {
			t.Fatalf("single Cell crossing: snapshot=%+v authority=%+v", snapshot, authority)
		}
	}
}
