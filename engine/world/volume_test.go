package world_test

import (
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
)

func TestQueryVolumeSlicesAcrossCells(t *testing.T) {
	space := setup(t)
	applyPlan(t, space, "split-volume-query", 1, divided(0))
	left := spawn(t, space, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: -2}})
	right := spawn(t, space, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: 2}})
	spawn(t, space, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: 2, Y: 2}})

	xy := foundation.Bounds{Min: foundation.Vec2{X: -5, Y: -5}, Max: foundation.Vec2{X: 5, Y: 5}}
	ball, err := interest.NewSphere(foundation.Vec3{Z: 1.5}, 2.5)
	if err != nil {
		t.Fatal(err)
	}
	box := foundation.Bounds3{Min: foundation.Vec3{X: -5, Y: -5}, Max: foundation.Vec3{X: 5, Y: 5, Z: 4}}
	fov, err := interest.NewFrustum(box, [6]interest.Plane{
		{Normal: foundation.Vec3{X: 1, Y: 1, Z: 1}},
		{Normal: foundation.Vec3{X: 1, Y: -1, Z: 1}},
		{Normal: foundation.Vec3{X: -1, Y: 1, Z: 1}},
		{Normal: foundation.Vec3{X: -1, Y: -1, Z: 1}},
		{Normal: foundation.Vec3{Z: 1}, Offset: -1},
		{Normal: foundation.Vec3{Z: -1}, Offset: 3},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, section := range []struct {
		name  string
		z     float64
		slice func(float64, foundation.Bounds) (interest.Region, bool, error)
	}{{"sphere", 0, ball.SliceXY}, {"frustum", 2, fov.SliceXY}} {
		t.Run(section.name, func(t *testing.T) {
			region, ok, err := section.slice(section.z, xy)
			if err != nil || !ok {
				t.Fatalf("could not slice volume: %v %v", ok, err)
			}
			views, err := space.Query(region)
			if err != nil || len(views) != 2 || views[0].ID != left || views[1].ID != right {
				t.Fatalf("cross-cell slice query returned %+v, %v", views, err)
			}
		})
	}
}
