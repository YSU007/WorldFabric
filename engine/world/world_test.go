package world_test

import (
	"context"
	"errors"
	"math"
	"reflect"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
)

var bounds = foundation.Bounds{
	Min: foundation.Vec2{X: -64, Y: -64}, Max: foundation.Vec2{X: 64, Y: 64},
}

func config(id foundation.SpaceID, cell foundation.CellID) world.SpaceConfig {
	return world.SpaceConfig{ID: id, Cell: cell, Bounds: bounds, ChunkSize: 8, IndexSize: 3,
		TickInterval: time.Second, EventLimit: 3}
}

func setup(t testing.TB) *world.Space {
	t.Helper()
	w, err := world.New(world.Config{ID: "earth", Spaces: []world.SpaceConfig{config("map", "cell")}})
	if err != nil {
		t.Fatal(err)
	}
	s, found := w.Space("map")
	if !found {
		t.Fatal("space missing")
	}
	return s
}

func spawn(t testing.TB, s *world.Space, spec entity.Spec) foundation.EntityID {
	t.Helper()
	id, err := s.Spawn(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func TestWorldIdentityAndChunkAddressing(t *testing.T) {
	cfg := world.Config{ID: "earth", Spaces: []world.SpaceConfig{config("map", "first"), config("interior", "second")}}
	w, err := world.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	mapSpace, _ := w.Space("map")
	interior, _ := w.Space("interior")
	if w.ID() != "earth" || mapSpace.Cell() == interior.Cell() ||
		spawn(t, mapSpace, entity.Spec{Kind: "npc"}) == spawn(t, interior, entity.Spec{Kind: "npc"}) {
		t.Fatal("world identity collision")
	}
	chunk, err := mapSpace.ChunkAt(foundation.Vec2{X: -0.25, Y: 8})
	if err != nil || chunk.World != "earth" || chunk.Space != "map" || chunk.X != -1 || chunk.Y != 1 {
		t.Fatalf("chunk = %+v, %v", chunk, err)
	}
	if _, err := mapSpace.ChunkAt(bounds.Max); !errors.Is(err, world.ErrOutOfWorld) {
		t.Fatalf("upper boundary accepted: %v", err)
	}
	cfg.Spaces[1].Cell = "first"
	if _, err := world.New(cfg); !errors.Is(err, world.ErrConfig) {
		t.Fatalf("duplicate cell accepted: %v", err)
	}
}

func TestWorldTickAOIAndEventReplay(t *testing.T) {
	run := func() []interest.Frame {
		ctx := context.Background()
		s := setup(t)
		rover := spawn(t, s, entity.Spec{Kind: "rover", Position: foundation.Vec2{X: -3}, Velocity: foundation.Vec2{X: 2}})
		observer := s.NewObserver()
		area, _ := interest.Circle(foundation.Vec2{}, 2)
		allow := func(entity.View) bool { return true }
		event, err := s.Schedule(ctx, foundation.SimTime(3500*time.Millisecond), entity.Command{Target: rover, Kind: entity.Move})
		if err != nil {
			t.Fatal(err)
		}
		want := []interest.ChangeKind{interest.Enter, interest.Update, interest.Leave, interest.Enter, interest.Update}
		var frames []interest.Frame
		for i, expected := range want {
			result, err := s.Step(ctx)
			if err != nil || result.Tick != foundation.TickID(i+1) || len(result.MotionErrors) != 0 {
				t.Fatalf("step = %+v, %v", result, err)
			}
			if i == 3 {
				if len(result.Events) != 1 || result.Events[0].ID != event || result.Events[0].Err != nil {
					t.Fatalf("scheduled move = %+v", result.Events)
				}
			} else if len(result.Events) != 0 {
				t.Fatalf("event at wrong tick: %+v", result)
			}
			frame, err := observer.Pull(area, allow)
			if err != nil || len(frame.Changes) != 1 || frame.Changes[0].ID != rover || frame.Changes[0].Kind != expected {
				t.Fatalf("tick %d frame = %+v, %v", result.Tick, frame, err)
			}
			frames = append(frames, frame)
		}
		frame, err := observer.Resync(area, allow)
		if err != nil || !frame.Reset || len(frame.Changes) != 1 {
			t.Fatalf("resync = %+v, %v", frame, err)
		}
		frame, err = observer.Pull(area, nil)
		if err != nil || len(frame.Changes) != 1 || frame.Changes[0].Kind != interest.Leave {
			t.Fatalf("permission removal = %+v, %v", frame, err)
		}
		return frames
	}
	if first, second := run(), run(); !reflect.DeepEqual(first, second) {
		t.Fatalf("logical replay differs: %+v vs %+v", first, second)
	}
}

func TestRejectedWritesAndTimerInputs(t *testing.T) {
	ctx := context.Background()
	s := setup(t)
	id := spawn(t, s, entity.Spec{Kind: "npc", Position: foundation.Vec2{X: 63}, Velocity: foundation.Vec2{X: 1}})
	before, _ := s.Snapshot(id)
	command := entity.Command{Target: id, Kind: entity.Move, Vector: bounds.Max}
	if err := s.Apply(ctx, command); !errors.Is(err, world.ErrOutOfWorld) {
		t.Fatalf("invalid move = %v", err)
	}
	if got, _ := s.Snapshot(id); !reflect.DeepEqual(got, before) {
		t.Fatal("rejected move changed entity")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.Step(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled step = %v", err)
	}
	tick, now := s.Time()
	if tick != 0 || now != 0 {
		t.Fatal("cancelled step advanced the clock")
	}
	data := []byte("copy")
	deadline := foundation.SimTime(time.Second)
	event, err := s.Schedule(ctx, deadline, entity.Command{
		Target: id, Kind: entity.SetComponent, Key: "name", Component: entity.Component{Public: true, Data: data},
	})
	if err != nil {
		t.Fatal(err)
	}
	data[0] = 'n'
	result, err := s.Step(ctx)
	if err != nil || len(result.Events) != 1 || result.Events[0].ID != event || result.Events[0].Err != nil {
		t.Fatalf("step = %+v, %v", result, err)
	}
	got, _ := s.Snapshot(id)
	if got.Position != before.Position || got.Velocity != (foundation.Vec2{}) || string(got.Components["name"].Data) != "copy" {
		t.Fatalf("boundary or timer copy: %+v", got)
	}
	if _, err := s.Schedule(ctx, deadline, entity.Command{Target: id, Kind: entity.Despawn}); !errors.Is(err, simulation.ErrDeadline) {
		t.Fatalf("elapsed timer = %v", err)
	}
	if err := s.Apply(ctx, entity.Command{Target: id, Kind: entity.Despawn}); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.Snapshot(id); ok {
		t.Fatal("despawned entity remains")
	}
}

func TestTimerAtLastTick(t *testing.T) {
	ctx := context.Background()
	cfg := config("map", "cell")
	cfg.TickInterval = time.Duration(math.MaxInt64 - 8)
	w, err := world.New(world.Config{ID: "earth", Spaces: []world.SpaceConfig{cfg}})
	if err != nil {
		t.Fatal(err)
	}
	s, _ := w.Space("map")
	id := spawn(t, s, entity.Spec{Kind: "npc"})
	despawn := entity.Command{Target: id, Kind: entity.Despawn}
	if _, err := s.Schedule(ctx, foundation.SimTime(math.MaxInt64), despawn); !errors.Is(err, simulation.ErrDeadline) {
		t.Fatalf("unreachable deadline accepted: %v", err)
	}
	last := foundation.SimTime(cfg.TickInterval)
	if _, err := s.Schedule(ctx, last, despawn); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Schedule(ctx, last, despawn); err != nil {
		t.Fatal(err)
	}
	result, err := s.Step(ctx)
	if err != nil || result.Time != last || len(result.Events) != 2 || result.Events[0].Err != nil ||
		!errors.Is(result.Events[1].Err, entity.ErrNotFound) {
		t.Fatalf("last tick = %+v, %v", result, err)
	}
	if _, err := s.Step(ctx); !errors.Is(err, world.ErrExhausted) {
		t.Fatalf("overflow step = %v", err)
	}
}

func TestConcurrentReadsAndWrites(t *testing.T) {
	s := setup(t)
	id := spawn(t, s, entity.Spec{Kind: "npc"})
	area, _ := interest.Rectangle(bounds)
	var workers sync.WaitGroup
	for worker := range 8 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for i := range 128 {
				if worker%2 == 0 {
					err := s.Apply(context.Background(), entity.Command{Target: id, Kind: entity.Move,
						Vector: foundation.Vec2{X: float64(i % 63), Y: float64(worker)}})
					if err != nil {
						t.Error(err)
						return
					}
				} else {
					views, err := s.Query(area)
					if err != nil || len(views) != 1 || views[0].ID != id {
						t.Errorf("concurrent query = %+v, %v", views, err)
						return
					}
				}
			}
		}()
	}
	workers.Wait()
}

func TestRunnerCancelAndSingleOwner(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cfg := config("map", "cell")
	cfg.TickInterval = time.Millisecond
	w, err := world.New(world.Config{ID: "earth", Spaces: []world.SpaceConfig{cfg}})
	if err != nil {
		t.Fatal(err)
	}
	s, _ := w.Space("map")
	err = s.Run(ctx, func(r world.TickResult) error {
		if r.Tick != 1 || r.Time != foundation.SimTime(cfg.TickInterval) {
			t.Errorf("runner result = %+v", r)
		}
		if err := s.Run(ctx, nil); !errors.Is(err, world.ErrRunning) {
			t.Errorf("second runner = %v", err)
		}
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("runner exit = %v", err)
	}
}

func BenchmarkEntityMove(b *testing.B) {
	s := setup(b)
	id := spawn(b, s, entity.Spec{Kind: "moving"})
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		command := entity.Command{Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: float64(i%2 + 1)}}
		if err := s.Apply(ctx, command); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStableAOI(b *testing.B) {
	s := setup(b)
	for i := range 1024 {
		spawn(b, s, entity.Spec{Kind: "npc", Position: foundation.Vec2{X: float64(i%32) - 16, Y: float64(i/32) - 16}})
	}
	area, _ := interest.Circle(foundation.Vec2{}, 8)
	observer := s.NewObserver()
	allow := func(entity.View) bool { return true }
	if _, err := observer.Pull(area, allow); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		frame, err := observer.Pull(area, allow)
		if err != nil || len(frame.Changes) != 0 {
			b.Fatalf("frame = %+v, %v", frame, err)
		}
	}
}

func BenchmarkTick1024Movers(b *testing.B) {
	benchmarkTick1024Movers(b, setup(b))
}

func BenchmarkTick1024MoversWithSpatialTiles(b *testing.B) {
	cfg := config("map", "cell")
	cfg.SpatialTileDepth = 6
	kernel, err := world.New(world.Config{ID: "earth", Spaces: []world.SpaceConfig{cfg}})
	if err != nil {
		b.Fatal(err)
	}
	space, _ := kernel.Space("map")
	benchmarkTick1024Movers(b, space)
}

func BenchmarkTick1024MoversWithSpatialKindTiles(b *testing.B) {
	cfg := config("map", "cell")
	cfg.SpatialTileDepth = 6
	cfg.SpatialTileKinds = []string{"npc", "player"}
	kernel, err := world.New(world.Config{ID: "earth", Spaces: []world.SpaceConfig{cfg}})
	if err != nil {
		b.Fatal(err)
	}
	space, _ := kernel.Space("map")
	benchmarkTick1024Movers(b, space)
	b.StopTimer()
	page, err := space.InspectSpatialTileKind(context.Background(), world.SpatialTileRange{Width: 1, Height: 1}, "npc")
	if err != nil || page.EntityCount != 1024 || page.Tiles[0].Entities != 1024 {
		b.Fatalf("benchmark must preserve exact logical totals: %+v / %v", page, err)
	}
}

func benchmarkTick1024Movers(b *testing.B, s *world.Space) {
	ctx := context.Background()
	ids := make([]foundation.EntityID, 1024)
	for i := range ids {
		ids[i] = spawn(b, s, entity.Spec{Kind: "npc", Position: foundation.Vec2{X: float64(i%32) - 16, Y: float64(i/32) - 16},
			Velocity: foundation.Vec2{X: 1}})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		if i%32 == 0 {
			b.StopTimer()
			for j, id := range ids {
				err := s.Apply(ctx, entity.Command{Target: id, Kind: entity.Move, Vector: foundation.Vec2{
					X: float64(j%32) - 16, Y: float64(j/32) - 16,
				}})
				if err != nil {
					b.Fatal(err)
				}
			}
			b.StartTimer()
		}
		result, err := s.Step(ctx)
		if err != nil || len(result.MotionErrors) != 0 {
			b.Fatalf("tick = %+v, %v", result, err)
		}
	}
}

func BenchmarkTick1024MoversWithSpatialMoverAndKindTiles(b *testing.B) {
	benchmarkMoverAndKindTileMaintenance(b, false)
}

func BenchmarkTick1024MoversWithMeasuredTileMaintenance(b *testing.B) {
	benchmarkMoverAndKindTileMaintenance(b, true)
}

func benchmarkMoverAndKindTileMaintenance(b *testing.B, timing bool) {
	b.Helper()
	cfg := config("map", "cell")
	cfg.SpatialTileDepth = 6
	cfg.SpatialTileKinds = []string{"npc", "player"}
	cfg.SpatialTileMovers = true
	cfg.SpatialTileTiming = timing
	kernel, err := world.New(world.Config{ID: "earth", Spaces: []world.SpaceConfig{cfg}})
	if err != nil {
		b.Fatal(err)
	}
	space, _ := kernel.Space("map")
	benchmarkTick1024Movers(b, space)
	b.StopTimer()
	if timing {
		diagnostics, err := space.InspectDiagnostics()
		if err != nil || diagnostics.TileMaintenance.Operations == 0 || diagnostics.TileMaintenance.ElapsedNS == 0 {
			b.Fatalf("benchmark did not measure real tile maintenance: %+v / %v", diagnostics.TileMaintenance, err)
		}
	}
	page, err := space.InspectSpatialMoverTiles(context.Background(), world.SpatialTileRange{Width: 1, Height: 1})
	if err != nil || page.EntityCount != 1024 || page.Tiles[0].Entities != 1024 {
		b.Fatalf("benchmark lost scheduled movers: %+v / %v", page, err)
	}
}
