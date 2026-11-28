package distributed_test

import (
	"slices"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/internal/profilemesh"
)

func TestNativeVolumeSlicesFilterRemoteAOICandidates(t *testing.T) {
	c := startAuthorityCluster(t)
	runtime, err := profilemesh.New(c.config, []string{c.west, c.east}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	var want []foundation.EntityID
	for i, position := range []foundation.Vec2{{X: -2, Y: 1}, {X: 2, Y: 1}, {X: 2.5, Y: 2.5}} {
		id, err := runtime.Spawn(c.ctx, entity.Spec{Kind: "interest-target", Position: position})
		if err != nil {
			t.Fatal(err)
		}
		if i < 2 {
			want = append(want, id)
		}
	}
	sphere, err := interest.NewSphere(foundation.Vec3{Z: 1}, 3)
	if err != nil {
		t.Fatal(err)
	}
	frustum, err := interest.NewFrustum(foundation.Bounds3{
		Min: foundation.Vec3{X: -3, Y: -3, Z: -1},
		Max: foundation.Vec3{X: 3, Y: 3, Z: 1},
	}, [6]interest.Plane{
		{Normal: foundation.Vec3{X: 1}, Offset: 3},
		{Normal: foundation.Vec3{X: -1}, Offset: 3},
		{Normal: foundation.Vec3{Y: 1}, Offset: 3},
		{Normal: foundation.Vec3{Z: 1}, Offset: 1},
		{Normal: foundation.Vec3{Z: -1}, Offset: 1},
		{Normal: foundation.Vec3{X: -1, Y: -1}, Offset: 3},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, shape := range []struct {
		name    string
		sliceXY func(float64, foundation.Bounds) (interest.Region, bool, error)
	}{{"sphere", sphere.SliceXY}, {"frustum", frustum.SliceXY}} {
		t.Run(shape.name, func(t *testing.T) {
			region, ok, err := shape.sliceXY(0, c.config.Bounds)
			if err != nil || !ok {
				t.Fatalf("expected nonempty slice: %t, %v", ok, err)
			}
			if !region.Bounds().Contains(foundation.Vec2{X: 2.5, Y: 2.5}) {
				t.Fatal("excluded point must still be in the remote candidate rectangle")
			}
			views, err := runtime.Query(c.ctx, region)
			if err != nil {
				t.Fatal(err)
			}
			got := make([]foundation.EntityID, len(views))
			for i, view := range views {
				got[i] = view.ID
			}
			slices.Sort(got)
			if !slices.Equal(got, want) {
				t.Fatalf("both owners should appear exactly once and the rectangle-only point should be removed: %v, want %v", got, want)
			}
		})
	}
}
