package slg_test

import (
	"context"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/profiles/slg"
)

// localCameraProbe observes which optional local query the camera selects.
type localCameraProbe struct {
	*profile.Local
	rectangles, masks, scans int
	candidates               []entity.View
}

func (p *localCameraProbe) Query(ctx context.Context, region interest.Region) ([]entity.View, error) {
	p.scans++
	return p.Local.Query(ctx, region)
}

func (p *localCameraProbe) QueryCandidates(ctx context.Context, regions []foundation.Bounds, globalKind string) ([]entity.View, error) {
	p.rectangles++
	views, err := p.Local.QueryCandidates(ctx, regions, globalKind)
	p.candidates = views
	return views, err
}

func (p *localCameraProbe) QueryChunkCandidates(ctx context.Context, bounds foundation.Bounds,
	coverage *interest.ChunkCoverage, globalKind string,
) ([]entity.View, error) {
	p.masks++
	views, err := p.Local.QueryChunkCandidates(ctx, bounds, coverage, globalKind)
	p.candidates = views
	return views, err
}

func TestLocalCameraCandidatesProjectTrajectoriesBeforeVisibility(t *testing.T) {
	ctx := context.Background()
	f := fixture(t)
	f.config.CameraChunkCoverage = true
	const privateKey = "test.private"
	lod := f.config.Levels[0]
	lod.Components = append(lod.Components, slg.OwnerKey, slg.RouteKey, privateKey)
	f.config.Levels[0] = lod

	probe := &localCameraProbe{Local: f.local}
	indexed := game(t, probe, f.config)
	fallback := game(t, struct{ profile.PlanRuntime }{f.local}, f.config)
	focus := slg.Camera{Bounds: foundation.Bounds{
		Min: foundation.Vec2{X: 4}, Max: foundation.Vec2{X: 5, Y: 1},
	}}
	inbound := troop(t, indexed, "blue", -6)
	outbound := troop(t, indexed, "blue", 4.5)
	for _, route := range []struct {
		id foundation.EntityID
		x  float64
	}{{inbound, 14}, {outbound, -12}} {
		if err := indexed.March(ctx, "blue", slg.MarchRequest{
			ID: "camera-march", Troop: route.id, Speed: 4, Waypoints: []foundation.Vec2{{X: route.x}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	hidden, err := indexed.AddCity(ctx, "red", "hidden", foundation.Vec2{X: 4, Y: .75})
	if err != nil {
		t.Fatal(err)
	}
	resource, err := f.local.Spawn(ctx, entity.Spec{
		Kind: slg.KindResource, Position: foundation.Vec2{X: 4.5, Y: .5},
		Components: map[string]entity.Component{
			slg.NameKey:   {Public: true, Data: []byte("mine")},
			slg.AmountKey: {Public: true, Data: []byte("7")},
			privateKey:    {Data: []byte("stored private value")},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	coarseOnly, err := indexed.AddResource(ctx, "outside-camera", foundation.Vec2{X: 6, Y: .5}, 1)
	if err != nil {
		t.Fatal(err)
	}
	gap, err := indexed.AddResource(ctx, "unselected-chunk", foundation.Vec2{X: 9, Y: .5}, 1)
	if err != nil {
		t.Fatal(err)
	}
	distant, err := indexed.AddResource(ctx, "selected-distant-chunk", foundation.Vec2{X: 12, Y: .25}, 1)
	if err != nil {
		t.Fatal(err)
	}
	stored, ok := f.space.Snapshot(resource)
	if !ok || string(stored.Components[privateKey].Data) != "stored private value" {
		t.Fatal("missing private field in authoritative fixture")
	}
	before, err := indexed.Camera(ctx, "blue", focus)
	if _, present := viewByID(before.Entities, inbound); err != nil || present {
		t.Fatalf("inbound troop appeared before its projection entered the camera: %+v %v", before, err)
	}
	f.now = f.start.Add(2500 * time.Millisecond)
	if state := troopState(t, indexed, "blue", inbound); state.StoredPosition.X != -6 || state.Position.X != 4 ||
		focus.Bounds.Contains(state.StoredPosition) || !focus.Bounds.Contains(state.Position) {
		t.Fatalf("trajectory fixture does not cross the camera boundary: %+v", state)
	}

	focal := []slg.CameraRequest{{Actor: "blue", Camera: focus}, {Actor: "red", Camera: focus}}
	overflow := append([]slg.CameraRequest{}, focal...)
	// The two focal cameras share one rectangle. Every additional point is
	// distinct, bringing the union above the precise region budget.
	for i := range profile.MaxCandidateRegions {
		point := foundation.Vec2{X: 12 + float64(i)/1024, Y: .25}
		overflow = append(overflow, slg.CameraRequest{
			Actor: "blue", Camera: slg.Camera{Bounds: foundation.Bounds{Min: point, Max: point}},
		})
	}

	for _, tc := range []struct {
		name              string
		requests          []slg.CameraRequest
		rectangles, masks int
	}{
		{"rectangles", focal, 1, 0},
		{"chunk-coverage", overflow, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			*probe = localCameraProbe{Local: f.local}
			got, err := indexed.CameraBatch(ctx, tc.requests)
			if err != nil {
				t.Fatal(err)
			}
			if probe.rectangles != tc.rectangles || probe.masks != tc.masks || probe.scans != 0 {
				t.Fatalf("camera query path: rectangles=%d masks=%d scans=%d", probe.rectangles, probe.masks, probe.scans)
			}
			want, err := fallback.CameraBatch(ctx, tc.requests)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("candidate scenes differ from full-world scan: got %v cameras, want %v, error %v", len(got), len(want), err)
			}
			incoming, found := viewByID(probe.candidates, inbound)
			if !found || incoming.Position.X != -6 || len(incoming.Components[slg.RouteKey]) == 0 {
				t.Fatalf("trusted query did not return the stored anchor and route: %+v", incoming)
			}
			candidate, found := viewByID(probe.candidates, resource)
			if _, exposed := candidate.Components[privateKey]; !found || exposed {
				t.Fatal("localized static entity missing or its private component became public")
			}
			_, containsCoarse := viewByID(probe.candidates, coarseOnly)
			_, containsGap := viewByID(probe.candidates, gap)
			if containsCoarse != (tc.masks == 1) || containsGap {
				t.Fatalf("incorrect spatial candidates: coarse-only=%t unselected-chunk=%t", containsCoarse, containsGap)
			}
			blue, red := got[0].Entities, got[1].Entities
			projected, found := viewByID(blue, inbound)
			if !found || len(blue) != 2 || projected.Position.X != 4 || string(projected.Components[slg.StatusKey]) != string(slg.Marching) {
				t.Fatalf("blue camera omitted or misplaced projected troop: %+v", blue)
			}
			if _, found := viewByID(blue, resource); !found {
				t.Fatalf("blue camera omitted localized static state: %+v", blue)
			}
			if _, found := viewByID(red, hidden); !found || len(red) != 2 {
				t.Fatalf("red camera lost authorized city or gained an invisible entity: %+v", red)
			}
			for _, scene := range got {
				for _, view := range scene.Entities {
					for _, key := range []string{slg.OwnerKey, slg.RouteKey, privateKey} {
						if _, exposed := view.Components[key]; exposed {
							t.Fatalf("camera leaked component %q of entity %d", key, view.ID)
						}
					}
				}
			}
			if tc.masks != 0 {
				if _, found := viewByID(got[len(focal)].Entities, distant); !found {
					t.Fatalf("chunk coverage omitted the distant selected static entity: %+v", got[len(focal)])
				}
			}
		})
	}
}

func viewByID(views []entity.View, id foundation.EntityID) (entity.View, bool) {
	for _, view := range views {
		if view.ID == id {
			return view, true
		}
	}
	return entity.View{}, false
}
