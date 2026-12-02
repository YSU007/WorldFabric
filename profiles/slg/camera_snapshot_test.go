package slg_test

import (
	"context"
	"errors"
	"math"
	"math/rand"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/profiles/slg"
)

type cameraRuntime struct {
	profile.PlanRuntime
	calls int
	edit  func([]entity.View) []entity.View
}

func (r *cameraRuntime) Query(ctx context.Context, region interest.Region) ([]entity.View, error) {
	r.calls++
	views, err := r.PlanRuntime.Query(ctx, region)
	if err == nil && r.edit != nil {
		views = r.edit(views)
	}
	return views, err
}

func TestCameraBatchReadsOnceAtOneTrajectoryTime(t *testing.T) {
	ctx := context.Background()
	f := fixture(t)
	runtime := &cameraRuntime{PlanRuntime: f.local}
	var reads int
	count := false
	f.config.Now = func() time.Time {
		if !count {
			return f.now
		}
		at := f.now.Add(time.Duration(reads) * time.Second)
		reads++
		return at
	}
	f.config.Visibility = func(viewer string, v entity.View) bool {
		return v.Position.X > 0 && string(v.Components[slg.OwnerKey]) == viewer
	}
	g := game(t, runtime, f.config)
	id := troop(t, g, "blue", -6)
	if err := g.March(ctx, "blue", slg.MarchRequest{ID: "over-two-chunks", Troop: id, Speed: 2,
		Waypoints: []foundation.Vec2{{X: -2}, {X: 6}},
	}); err != nil {
		t.Fatal(err)
	}
	f.now = f.start.Add(3500 * time.Millisecond)
	count = true
	location := foundation.Vec2{X: 1}
	rectangle := foundation.Bounds{Min: location, Max: location}
	const detailedZoom, aggregateZoom = 0, 2
	requests := []slg.CameraRequest{
		{Actor: "blue", Camera: slg.Camera{Bounds: rectangle, Zoom: detailedZoom}},
		{Actor: "red", Camera: slg.Camera{Bounds: rectangle, Zoom: aggregateZoom}},
		{Actor: "blue", Camera: slg.Camera{Chunks: []foundation.GridCoord{{}, {}}, Zoom: aggregateZoom}},
	}
	scenes, err := g.CameraBatch(ctx, requests)
	if err != nil {
		t.Fatal(err)
	}
	if reads != 1 || runtime.calls != 1 {
		t.Fatalf("batch made %d clock reads and %d world queries", reads, runtime.calls)
	}
	if len(scenes) != len(requests) || len(scenes[0].Entities) != 1 ||
		scenes[0].Entities[0].ID != id || scenes[0].Entities[0].Position != location ||
		string(scenes[0].Entities[0].Components[slg.StatusKey]) != string(slg.Marching) {
		t.Fatalf("batch missed the interpolated troop between waypoints: %+v", scenes)
	}
	if len(scenes[1].Chunks) != 0 || !reflect.DeepEqual(scenes[2].Chunks, []slg.ChunkSummary{{Troops: 1}}) {
		t.Fatalf("fog or chunk deduplication incorrect: %+v", scenes)
	}
	if _, ok := scenes[0].Entities[0].Components[slg.OwnerKey]; ok {
		t.Fatal("projection disclosed authorization data")
	}

	count = false
	snapshot, err := g.CameraSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !snapshot.At().Equal(f.now) {
		t.Fatalf("snapshot time = %v, want %v", snapshot.At(), f.now)
	}
	f.now = f.now.Add(time.Second)
	for i := range 2 {
		scene, err := snapshot.Camera(ctx, requests[0].Actor, requests[0].Camera)
		if err != nil || len(scene.Entities) != 1 || scene.Entities[0].Position != location ||
			string(scene.Entities[0].Components[slg.StatusKey]) != string(slg.Marching) {
			t.Fatalf("snapshot read %d changed after capture: %+v, %v", i, scene, err)
		}
		scene.Entities[0].Components[slg.StatusKey][0] = '?'
	}
	if runtime.calls != 2 {
		t.Fatalf("snapshot observations made new runtime queries: %d", runtime.calls)
	}
}

func TestCameraSnapshotLatestViewBeforeFog(t *testing.T) {
	ctx := context.Background()
	f := fixture(t)
	runtime := &cameraRuntime{PlanRuntime: f.local}
	g := game(t, runtime, f.config)
	id, err := g.AddCity(ctx, "blue", "former port", foundation.Vec2{})
	if err != nil {
		t.Fatal(err)
	}
	runtime.edit = func(views []entity.View) []entity.View {
		current := views[0]
		current.Version++
		current.Components = map[string][]byte{slg.OwnerKey: []byte("red"), slg.NameKey: []byte("new port")}
		return append(views, current, views[0], current)
	}
	scenes, err := g.CameraBatch(ctx, []slg.CameraRequest{
		{Actor: "blue", Camera: slg.Camera{Bounds: field, Zoom: 2}},
		{Actor: "red", Camera: slg.Camera{Bounds: field, Zoom: 0}},
		{Actor: "red", Camera: slg.Camera{Bounds: field, Zoom: 2}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(scenes[0].Chunks) != 0 || len(scenes[1].Entities) != 1 ||
		scenes[1].Entities[0].ID != id || string(scenes[1].Entities[0].Components[slg.NameKey]) != "new port" ||
		!reflect.DeepEqual(scenes[2].Chunks, []slg.ChunkSummary{{Cities: 1}}) {
		t.Fatalf("snapshot used stale or repeated public views: %+v", scenes)
	}
}

func TestCameraSnapshotAndIndividualAgreeAcrossRandomizedViewports(t *testing.T) {
	ctx := context.Background()
	f := fixture(t)
	f.config.Levels[3] = slg.LOD{Kinds: []string{slg.KindTroop, slg.KindResource}, Components: []string{slg.NameKey}}
	g := game(t, f.local, f.config)
	random := rand.New(rand.NewSource(1971))
	for i := range 90 {
		pos := foundation.Vec2{X: float64(random.Intn(32) - 16), Y: float64(random.Intn(16) - 8)}
		owner := []string{"blue", "red"}[i%2]
		switch i % 5 {
		case 0:
			id, err := g.AddTroop(ctx, owner, "march", pos, 2)
			if err != nil {
				t.Fatal(err)
			}
			target := foundation.Vec2{X: -pos.X / 2, Y: pos.Y + .5}
			if err := g.March(ctx, owner, slg.MarchRequest{ID: "move", Troop: id, Speed: 2,
				Waypoints: []foundation.Vec2{target},
			}); err != nil {
				t.Fatal(err)
			}
		case 1, 2:
			if _, err := g.AddCity(ctx, owner, "town", pos); err != nil {
				t.Fatal(err)
			}
		default:
			if _, err := g.AddResource(ctx, "stone", pos, 3); err != nil {
				t.Fatal(err)
			}
		}
	}
	f.now = f.start.Add(780 * time.Millisecond)

	var requests []slg.CameraRequest
	for i := range 160 {
		minX := float64(random.Intn(42) - 21)
		minY := float64(random.Intn(28) - 14)
		bounds := foundation.Bounds{Min: foundation.Vec2{X: minX, Y: minY},
			Max: foundation.Vec2{X: minX + float64(random.Intn(18)), Y: minY + float64(random.Intn(12))},
		}
		camera := slg.Camera{Bounds: bounds, Zoom: i % 4}
		coord := foundation.GridCoord{X: int64(random.Intn(12) - 6), Y: int64(random.Intn(8) - 4)}
		switch i % 7 {
		case 1:
			camera.Chunks = []foundation.GridCoord{coord, coord, {X: coord.X - 1, Y: coord.Y}}
		case 2:
			camera.Bounds = foundation.Bounds{}
			camera.Chunks = []foundation.GridCoord{coord, coord}
		case 3:
			camera.Bounds = field
		case 4:
			camera.Bounds = foundation.Bounds{
				Min: foundation.Vec2{X: -math.MaxFloat64, Y: -math.MaxFloat64},
				Max: foundation.Vec2{X: math.MaxFloat64, Y: math.MaxFloat64},
			}
		case 5:
			camera.Bounds.Max = camera.Bounds.Min
		}
		requests = append(requests, slg.CameraRequest{Actor: []string{"blue", "red"}[i%2], Camera: camera})
	}
	batch, err := g.CameraBatch(ctx, requests)
	if err != nil {
		t.Fatal(err)
	}
	for i, request := range requests {
		single, err := g.Camera(ctx, request.Actor, request.Camera)
		if err != nil || !reflect.DeepEqual(single, batch[i]) {
			t.Fatalf("request %d (%+v), single=%+v batch=%+v err=%v", i, request, single, batch[i], err)
		}
	}
}

func TestCameraBatchInvalidAndCanceledDoNotPublishScenes(t *testing.T) {
	f := fixture(t)
	runtime := &cameraRuntime{PlanRuntime: f.local}
	g := game(t, runtime, f.config)
	ctx := context.Background()
	valid := slg.CameraRequest{Actor: "blue", Camera: slg.Camera{Bounds: field, Zoom: 0}}
	invalid := valid
	invalid.Camera.Zoom = 99
	if batch, err := g.CameraBatch(ctx, []slg.CameraRequest{valid, invalid}); !errors.Is(err, profile.ErrInput) || batch != nil || runtime.calls != 0 {
		t.Fatalf("invalid batch returned scenes or queried the engine: %+v, %v, %d calls", batch, err, runtime.calls)
	}
	snapshot, err := g.CameraSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := snapshot.Camera(canceled, valid.Actor, valid.Camera); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled snapshot returned %v", err)
	}
	if batch, err := g.CameraBatch(canceled, nil); !errors.Is(err, context.Canceled) || batch != nil {
		t.Fatalf("canceled empty batch returned %+v, %v", batch, err)
	}
}

type pagedCameraRuntime struct {
	cameraRuntime
	snapshots int
}

func (r *pagedCameraRuntime) QuerySnapshot(ctx context.Context, region interest.Region) ([]entity.View, error) {
	r.snapshots++
	return r.PlanRuntime.Query(ctx, region)
}

func TestFullCameraCapturesPreferSnapshotRuntime(t *testing.T) {
	ctx := context.Background()
	f := fixture(t)
	runtime := &pagedCameraRuntime{cameraRuntime: cameraRuntime{PlanRuntime: f.local}}
	g := game(t, runtime, f.config)
	resource, err := g.AddResource(ctx, "ore", foundation.Vec2{X: 6}, 1)
	if err != nil {
		t.Fatal(err)
	}
	p, err := g.CameraSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	reference := slg.CameraRequest{Actor: "blue", Camera: slg.Camera{Bounds: field}}
	expected, err := p.Camera(ctx, reference.Actor, reference.Camera)
	if err != nil || len(expected.Entities) != 1 || expected.Entities[0].ID != resource {
		t.Fatalf("full snapshot lost the resource: %+v, %v", expected, err)
	}
	scenes, err := g.CameraBatch(ctx, []slg.CameraRequest{reference, reference})
	if err != nil || len(scenes) != 2 || !reflect.DeepEqual(scenes[0], expected) || !reflect.DeepEqual(scenes[1], expected) {
		t.Fatalf("batch differed from the shared snapshot: %+v, %v", scenes, err)
	}
	if runtime.snapshots != 2 || runtime.calls != 0 {
		t.Fatalf("full captures used %d snapshots and %d ordinary queries", runtime.snapshots, runtime.calls)
	}
}
