package world_test

import (
	"context"
	"errors"
	"strconv"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
)

func TestSpatialTilesTrackCanonicalPlacementAcrossCells(t *testing.T) {
	ctx := context.Background()
	cfg := config("map", "base")
	cfg.SpatialTileDepth = 4
	cfg.GhostMargin = 4
	kernel, err := world.New(world.Config{ID: "tile-world", Spaces: []world.SpaceConfig{cfg, config("other", "other")}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("map")
	other, _ := kernel.Space("other")
	query := world.SpatialTileRange{Level: 1, Width: 2, Height: 2}
	assertCounts := func(want ...uint64) world.SpatialTileSnapshot {
		t.Helper()
		page, err := space.InspectSpatialTiles(ctx, query)
		if err != nil || len(page.Tiles) != len(want) {
			t.Fatalf("read tiles: %+v %v", page, err)
		}
		var sum uint64
		for i, tile := range page.Tiles {
			if tile.Entities != want[i] {
				t.Fatalf("tile %d: got %d want %d", i, tile.Entities, want[i])
			}
			sum += tile.Entities
		}
		if sum != page.EntityCount {
			t.Fatalf("page total %d, coverage sum %d", page.EntityCount, sum)
		}
		return page
	}
	initial := assertCounts(0, 0, 0, 0)
	actor := spawn(t, space, entity.Spec{Kind: "actor", Position: foundation.Vec2{X: -1, Y: 1}})
	resident := spawn(t, space, entity.Spec{Kind: "resident", Position: foundation.Vec2{X: 1, Y: 1}})
	placed := assertCounts(0, 0, 1, 1)
	if placed.Revision <= initial.Revision {
		t.Fatal("spawns did not revise tiles")
	}
	split := applyPlan(t, space, "tile-split", 1, divided(0))
	if _, ok := space.Ghost("base", resident); !ok {
		t.Fatal("acceptance fixture has no boundary Ghost")
	}
	afterSplit := assertCounts(0, 0, 1, 1)
	if afterSplit.TopologyVersion != split.Version || afterSplit.Revision != placed.Revision {
		t.Fatalf("stable tile counts disagreed with new topology %+v", afterSplit)
	}
	if err := space.Apply(ctx, entity.Command{Target: actor, Kind: entity.Move, Vector: foundation.Vec2{X: 0, Y: 1}}); err != nil {
		t.Fatal(err)
	}
	moved := assertCounts(0, 0, 0, 2)
	if authority, _ := space.Owner(actor); authority.Cell != "east" || moved.Revision <= placed.Revision {
		t.Fatalf("crossing was not applied to both ownership and tiles %+v %+v", authority, moved)
	}
	if err := space.Apply(ctx, entity.Command{Target: actor, Kind: entity.Move, Vector: cfg.Bounds.Max}); err == nil {
		t.Fatal("expected out-of-bounds move to fail")
	}
	if unchanged := assertCounts(0, 0, 0, 2); unchanged.Revision != moved.Revision {
		t.Fatal("failed move changed aggregate revision")
	}
	if err := space.Apply(ctx, entity.Command{Target: actor, Kind: entity.Despawn}); err != nil {
		t.Fatal(err)
	}
	assertCounts(0, 0, 0, 1)
	if _, err := other.InspectSpatialTiles(ctx, query); !errors.Is(err, world.ErrSpatialTilesDisabled) {
		t.Fatalf("disabled space exposed counts %v", err)
	}
}

func TestSpatialMoverTilesTrackRealTickSchedule(t *testing.T) {
	ctx := context.Background()
	cfg := config("map", "base")
	cfg.SpatialTileDepth, cfg.SpatialTileMovers, cfg.GhostMargin = 4, true, 4
	kernel, err := world.New(world.Config{ID: "moving-tiles", Spaces: []world.SpaceConfig{cfg}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("map")
	applyPlan(t, space, "mover-split", 1, divided(0))
	query := world.SpatialTileRange{Level: 1, Width: 2, Height: 2}
	read := func(west, east uint64) world.SpatialTileSnapshot {
		t.Helper()
		page, err := space.InspectSpatialMoverTiles(ctx, query)
		if err != nil || len(page.Tiles) != 4 {
			t.Fatalf("inspect mover tiles: %+v %v", page, err)
		}
		if page.EntityCount != west+east || page.Tiles[2].Entities != west || page.Tiles[3].Entities != east ||
			page.Tiles[0].Entities != 0 || page.Tiles[1].Entities != 0 {
			t.Fatalf("mover totals by quadrant are incorrect: %+v", page)
		}
		return page
	}
	read(0, 0)
	actor := spawn(t, space, entity.Spec{Kind: "mover", Position: foundation.Vec2{X: -0.1, Y: 1}, Velocity: foundation.Vec2{X: 1}})
	stationary := spawn(t, space, entity.Spec{Kind: "resident", Position: foundation.Vec2{X: 1, Y: 1}})
	if _, ok := space.Ghost("east", actor); !ok {
		t.Fatal("actual boundary replica not installed")
	}
	read(1, 0)
	for range 10 {
		result, err := space.Step(ctx)
		if err != nil || len(result.MotionErrors) != 0 {
			t.Fatalf("real tick: %+v %v", result, err)
		}
	}
	moved := read(0, 1)
	if ownership, _ := space.Owner(actor); ownership.Cell != "east" {
		t.Fatalf("actual mover did not cross Authority boundary: %+v", ownership)
	}
	apply := func(id foundation.EntityID, kind entity.CommandKind, vector foundation.Vec2) {
		t.Helper()
		if err := space.Apply(ctx, entity.Command{Target: id, Kind: kind, Vector: vector}); err != nil {
			t.Fatal(err)
		}
	}
	apply(stationary, entity.SetVelocity, foundation.Vec2{Y: 1})
	started := read(0, 2)
	apply(stationary, entity.SetVelocity, foundation.Vec2{Y: 2})
	if unchanged := read(0, 2); moved.Revision >= started.Revision || unchanged.Revision != started.Revision {
		t.Fatalf("speed change should preserve mover membership, previous %d new %d", started.Revision, unchanged.Revision)
	}
	apply(stationary, entity.SetVelocity, foundation.Vec2{})
	read(0, 1)
	apply(actor, entity.Despawn, foundation.Vec2{})
	read(0, 0)
	full, err := space.InspectSpatialTiles(ctx, query)
	if err != nil || full.EntityCount != 1 {
		t.Fatalf("all logical entities remain independent of mover counts: %+v %v", full, err)
	}
}

func TestSpatialTilePyramidMatchesIndependentReferenceAcrossSpaceShapes(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name          string
		width, height int
		population    int
	}{
		{name: "dense offset rectangle", width: 128, height: 32, population: 1000},
		{name: "sparse large rectangle", width: 1 << 20, height: 1 << 19, population: 37},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const originX, originY = -1024000, -256000
			cfg := config("map", "base")
			cfg.Bounds = foundation.Bounds{
				Min: foundation.Vec2{X: originX, Y: originY},
				Max: foundation.Vec2{X: float64(originX + tc.width), Y: float64(originY + tc.height)},
			}
			cfg.SpatialTileDepth = 8
			cfg.SpatialTileKinds = []string{"probe"}
			kernel, err := world.New(world.Config{ID: "reference", Spaces: []world.SpaceConfig{cfg}})
			if err != nil {
				t.Fatal(err)
			}
			space, _ := kernel.Space("map")
			left, right := cfg.Bounds, cfg.Bounds
			left.Max.X = float64(originX + tc.width/2)
			right.Min.X = left.Max.X
			applyPlan(t, space, "split-reference", 1, []partition.Cell{{ID: "base", Bounds: left}, {ID: "east", Bounds: right}})

			type placement struct {
				x, y  int
				probe bool
			}
			locations := make(map[foundation.EntityID]placement, tc.population)
			for i := range tc.population {
				x := (i * 78829) % tc.width
				y := (i * 25229) % tc.height
				kind := "unindexed"
				if i%4 == 0 {
					kind = "probe"
				}
				position := foundation.Vec2{X: float64(originX+x) + .125, Y: float64(originY+y) + .125}
				id := spawn(t, space, entity.Spec{Kind: kind, Position: position})
				locations[id] = placement{x: x, y: y, probe: kind == "probe"}
			}

			assertSample := func() {
				t.Helper()
				// Integer arithmetic is an independent reference for our offset integer-grid
				// coordinates, so no Runtime tile geometry participates in the oracle.
				for _, level := range []uint8{0, 1, 2, 3, 4} {
					size := 1 << level
					window := world.SpatialTileRange{Level: level, Width: uint16(size), Height: uint16(size)}
					counts := make([]uint64, size*size)
					kindCounts := make([]uint64, size*size)
					var probes uint64
					for _, position := range locations {
						at := (position.y*size/tc.height)*size + position.x*size/tc.width
						counts[at]++
						if position.probe {
							kindCounts[at]++
							probes++
						}
					}
					all, err := space.InspectSpatialTiles(ctx, window)
					if err != nil || all.EntityCount != uint64(len(locations)) || len(all.Tiles) != len(counts) || all.Bounds != cfg.Bounds {
						t.Fatalf("logical population at level %d: %+v %v", level, all, err)
					}
					kind, err := space.InspectSpatialTileKind(ctx, window, "probe")
					if err != nil || kind.EntityCount != probes || len(kind.Tiles) != len(counts) {
						t.Fatalf("classified population at level %d: %+v %v", level, kind, err)
					}
					for i, n := range counts {
						if all.Tiles[i].Entities != n || kind.Tiles[i].Entities != kindCounts[i] {
							t.Fatalf("level %d tile %d: logical %d != %d or classified %d != %d",
								level, i, all.Tiles[i].Entities, n, kind.Tiles[i].Entities, kindCounts[i])
						}
					}
				}
			}
			assertSample()
			for id, position := range locations {
				if id%5 == 0 {
					if err := space.Apply(ctx, entity.Command{Target: id, Kind: entity.Despawn}); err != nil {
						t.Fatal(err)
					}
					delete(locations, id)
					continue
				}
				if id%3 != 0 {
					continue
				}
				originalEast := position.x >= tc.width/2
				position.x = tc.width - 1 - position.x
				position.y = tc.height - 1 - position.y
				vector := foundation.Vec2{X: float64(originX+position.x) + .125, Y: float64(originY+position.y) + .125}
				if err := space.Apply(ctx, entity.Command{Target: id, Kind: entity.Move, Vector: vector}); err != nil {
					t.Fatal(err)
				}
				owner, ok := space.Owner(id)
				if !ok || (owner.Cell == "east") == originalEast {
					t.Fatalf("entity %d did not cross the real Cell boundary: %+v", id, owner)
				}
				locations[id] = position
			}
			assertSample()
		})
	}
}

func BenchmarkSparseTileCostByMapSize(b *testing.B) {
	const population = 128
	for _, size := range []int{1000, 10_000, 100_000, 1_000_000} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			ctx := context.Background()
			cfg := config("map", "base")
			half := float64(size) / 2
			cfg.Bounds = foundation.Bounds{Min: foundation.Vec2{X: -half, Y: -half}, Max: foundation.Vec2{X: half, Y: half}}
			cfg.SpatialTileDepth = 6
			window := world.SpatialTileRange{Level: 4, Width: 16, Height: 16}
			build := func(t testing.TB) *world.Space {
				t.Helper()
				kernel, err := world.New(world.Config{ID: "sparse-budget", Spaces: []world.SpaceConfig{cfg}})
				if err != nil {
					t.Fatal(err)
				}
				space, _ := kernel.Space("map")
				for i := range population {
					spawn(t, space, entity.Spec{Kind: "probe", Position: foundation.Vec2{
						X: half*(float64(i)/64-1) + .125,
						Y: half*(float64((i*37)%population)/64-1) + .125,
					}})
				}
				return space
			}
			b.Run("create-and-seed", func(b *testing.B) {
				b.ReportAllocs()
				for range b.N {
					build(b)
				}
			})
			b.Run("read-all-256-tiles", func(b *testing.B) {
				space := build(b)
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					page, err := space.InspectSpatialTiles(ctx, window)
					if err != nil || page.EntityCount != population || len(page.Tiles) != 256 {
						b.Fatalf("wrong sparse tile coverage: %+v %v", page, err)
					}
				}
			})
		})
	}
}

func TestSpatialPlanMoverTilesFollowRealEventQueue(t *testing.T) {
	ctx := context.Background()
	cfg := config("map", "base")
	cfg.Mode, cfg.SpatialTileDepth, cfg.SpatialTilePlanMovers = simulation.EventDriven, 4, true
	kernel, err := world.New(world.Config{ID: "plan-moving-tiles", Spaces: []world.SpaceConfig{cfg}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("map")
	applyPlan(t, space, "plan-mover-split", 1, divided(0))
	query := world.SpatialTileRange{Level: 1, Width: 2, Height: 2}
	read := func(west, east uint64) {
		t.Helper()
		page, err := space.InspectSpatialPlanMoverTiles(ctx, query)
		if err != nil || len(page.Tiles) != 4 || page.EntityCount != west+east || page.Tiles[2].Entities != west ||
			page.Tiles[3].Entities != east || page.Tiles[0].Entities != 0 || page.Tiles[1].Entities != 0 {
			t.Fatalf("queued movement totals for west=%d east=%d: %+v %v", west, east, page, err)
		}
		population, err := space.InspectPopulation(ctx)
		if err != nil || population.PlannedMovers == nil || *population.PlannedMovers != west+east || population.ScheduledMovers != nil {
			t.Fatalf("Space population does not match actual queued move targets: %+v %v", population, err)
		}
	}
	if _, err := space.InspectSpatialMoverTiles(ctx, query); !errors.Is(err, world.ErrSpatialTilesDisabled) {
		t.Fatalf("EventDriven enabled a fixed-velocity index: %v", err)
	}
	actor := spawn(t, space, entity.Spec{Kind: "marcher", Position: foundation.Vec2{X: -1, Y: 1}})
	read(0, 0)
	move := entity.Command{Target: actor, Kind: entity.Move, Vector: foundation.Vec2{X: 1, Y: 1}}
	first, err := space.Schedule(ctx, 1, move)
	if err != nil {
		t.Fatal(err)
	}
	move.Vector.X = -1
	if _, err := space.Schedule(ctx, 3, move); err != nil {
		t.Fatal(err)
	}
	read(1, 0)
	if !space.CancelEvent(first) {
		t.Fatal("the actual scheduled movement could not be cancelled")
	}
	read(1, 0)
	move.Vector.X = 1
	if _, err := space.Schedule(ctx, 2, move); err != nil {
		t.Fatal(err)
	}
	if result, err := space.Step(ctx); err != nil || result.Time != 2 {
		t.Fatalf("first live timer did not advance the entity: %+v %v", result, err)
	}
	read(0, 1)
	if result, err := space.Step(ctx); err != nil || result.Time != 3 {
		t.Fatalf("last live timer did not run: %+v %v", result, err)
	}
	read(0, 0)
	if _, err := space.Schedule(ctx, 4, move); err != nil {
		t.Fatal(err)
	}
	read(1, 0)
	if err := space.Apply(ctx, entity.Command{Target: actor, Kind: entity.Despawn}); err != nil {
		t.Fatal(err)
	}
	read(0, 0)
	if _, err := space.Step(ctx); err != nil {
		t.Fatal(err)
	}
	read(0, 0)
}
