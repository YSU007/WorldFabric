package interest_test

import (
	"errors"
	"math"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
)

var sliceWorld = foundation.Bounds{
	Min: foundation.Vec2{X: -10, Y: -10},
	Max: foundation.Vec2{X: 10, Y: 10},
}

func TestSphereSliceIncludesClosedBoundary(t *testing.T) {
	ball, err := interest.NewSphere(foundation.Vec3{Z: 2}, 5)
	if err != nil {
		t.Fatal(err)
	}
	region, ok, err := ball.SliceXY(5, sliceWorld)
	if err != nil || !ok || !region.Valid() ||
		region.Bounds() != (foundation.Bounds{Min: foundation.Vec2{X: -4, Y: -4}, Max: foundation.Vec2{X: 4, Y: 4}}) {
		t.Fatalf("unexpected spherical slice: %+v %v %v", region.Bounds(), ok, err)
	}
	if !region.Contains(foundation.Vec2{X: -4}) || !region.Contains(foundation.Vec2{Y: 4}) ||
		region.Contains(foundation.Vec2{X: math.Nextafter(4, 5)}) || region.Contains(foundation.Vec2{X: 3, Y: 3}) {
		t.Fatal("closed slice membership differs from the radius-four disk")
	}
	if !ball.Contains(foundation.Vec3{X: 4, Z: 5}) || ball.Contains(foundation.Vec3{X: 4, Z: math.Nextafter(5, 6)}) {
		t.Fatal("sphere lost its Z membership boundary")
	}

	tangent, ok, err := ball.SliceXY(7, sliceWorld)
	if err != nil || !ok || tangent.Bounds() != (foundation.Bounds{}) || !tangent.Contains(foundation.Vec2{}) {
		t.Fatalf("point of tangency was not retained: %+v %v %v", tangent.Bounds(), ok, err)
	}
	outside := foundation.Bounds{Min: foundation.Vec2{X: 3, Y: 3}, Max: foundation.Vec2{X: 4, Y: 4}}
	for _, test := range []struct {
		z      float64
		bounds foundation.Bounds
	}{{math.Nextafter(7, 8), sliceWorld}, {5, outside}} {
		if region, ok, err := ball.SliceXY(test.z, test.bounds); err != nil || ok || region.Valid() {
			t.Fatalf("empty sphere slice returned %+v %v %v", region, ok, err)
		}
	}
}

func viewPlanes() [6]interest.Plane {
	return [6]interest.Plane{
		{Normal: foundation.Vec3{X: 1, Y: 1, Z: 1}},
		{Normal: foundation.Vec3{X: 1, Y: -1, Z: 1}},
		{Normal: foundation.Vec3{X: -1, Y: 1, Z: 1}},
		{Normal: foundation.Vec3{X: -1, Y: -1, Z: 1}},
		{Normal: foundation.Vec3{Z: 1}, Offset: -1},
		{Normal: foundation.Vec3{Z: -1}, Offset: 5},
	}
}

func viewBounds() foundation.Bounds3 {
	return foundation.Bounds3{
		Min: foundation.Vec3{X: -4, Y: -4, Z: -1},
		Max: foundation.Vec3{X: 4, Y: 4, Z: 8},
	}
}

func TestFrustumSliceAppliesFOVAndDeclaredClippingBox(t *testing.T) {
	f, err := interest.NewFrustum(viewBounds(), viewPlanes())
	if err != nil {
		t.Fatal(err)
	}
	clip := sliceWorld
	clip.Min.X = -0.5
	region, ok, err := f.SliceXY(2, clip)
	if err != nil || !ok || region.Bounds() != (foundation.Bounds{
		Min: foundation.Vec2{X: -0.5, Y: -2}, Max: foundation.Vec2{X: 2, Y: 2},
	}) {
		t.Fatalf("wrong frustum section bounds: %+v %v %v", region.Bounds(), ok, err)
	}
	for _, p := range []foundation.Vec2{{X: -0.5, Y: 1.5}, {X: 2}, {Y: -2}, {X: 1, Y: 1}} {
		if !region.Contains(p) {
			t.Fatalf("FOV facet or axis edge was lost: %+v", p)
		}
	}
	for _, p := range []foundation.Vec2{{X: -1}, {X: 1.25, Y: 1.25}, {X: math.Nextafter(1, 2), Y: 1}} {
		if region.Contains(p) {
			t.Fatalf("outside FOV or world was accepted: %+v", p)
		}
	}
	if !f.Contains(foundation.Vec3{X: 1, Z: 1}) || !f.Contains(foundation.Vec3{X: 4, Y: 1, Z: 5}) ||
		f.Contains(foundation.Vec3{X: 5, Z: 5}) || f.Contains(foundation.Vec3{Z: math.Nextafter(1, 0)}) {
		t.Fatal("incorrect near/far or AABB classification")
	}
	if _, ok, err := f.SliceXY(math.Nextafter(5, 6), sliceWorld); err != nil || ok {
		t.Fatalf("plane beyond far clip: %v %v", ok, err)
	}
	point := foundation.Vec2{X: 1, Y: 1}
	touch, ok, err := f.SliceXY(2, foundation.Bounds{Min: point, Max: point})
	if err != nil || !ok || touch.Bounds().Min != point || touch.Bounds().Max != point || !touch.Contains(point) {
		t.Fatalf("world clip lost a single-point section: %+v %v %v", touch.Bounds(), ok, err)
	}
}

func TestVolumeSlicesAgreeWithIntegerGeometry(t *testing.T) {
	ball, err := interest.NewSphere(foundation.Vec3{}, 5)
	if err != nil {
		t.Fatal(err)
	}
	clip := viewBounds()
	frustum, err := interest.NewFrustum(clip, viewPlanes())
	if err != nil {
		t.Fatal(err)
	}
	for z := -1; z <= 6; z++ {
		sphereSlice, _, err := ball.SliceXY(float64(z), sliceWorld)
		if err != nil {
			t.Fatal(err)
		}
		frustumSlice, _, err := frustum.SliceXY(float64(z), sliceWorld)
		if err != nil {
			t.Fatal(err)
		}
		for x := -5; x <= 5; x++ {
			for y := -5; y <= 5; y++ {
				p := foundation.Vec2{X: float64(x), Y: float64(y)}
				p3 := foundation.Vec3{X: p.X, Y: p.Y, Z: float64(z)}
				inBall := x*x+y*y+z*z <= 25
				if sphereSlice.Contains(p) != inBall || ball.Contains(p3) != inBall {
					t.Fatalf("sphere disagrees with integer distance at %v", p3)
				}
				// The independent FOV equation comes from the four side
				// planes and excludes both near/far and XY clipping.
				inFOV := z >= 1 && z <= 5 && x >= -4 && x <= 4 && y >= -4 && y <= 4 &&
					max(x, -x)+max(y, -y) <= z
				if frustumSlice.Contains(p) != inFOV || frustum.Contains(p3) != inFOV {
					t.Fatalf("frustum disagrees with integer FOV at %v", p3)
				}
			}
		}
	}
}

func TestVolumeExtremesAndConservativeRounding(t *testing.T) {
	maxFloat := math.MaxFloat64
	ball, err := interest.NewSphere(foundation.Vec3{X: -maxFloat}, maxFloat)
	if err != nil {
		t.Fatal(err)
	}
	world := foundation.Bounds{Max: foundation.Vec2{X: math.SmallestNonzeroFloat64}}
	p, ok, err := ball.SliceXY(0, world)
	if err != nil || !ok || !p.Contains(foundation.Vec2{}) || p.Contains(world.Max) || ball.Contains(foundation.Vec3{X: world.Max.X}) {
		t.Fatalf("large sphere rounded a subnormal coordinate onto the surface: %+v %v %v", p, ok, err)
	}

	planes := [6]interest.Plane{
		{Normal: foundation.Vec3{X: maxFloat, Y: -maxFloat, Z: maxFloat}, Offset: -maxFloat},
		{Normal: foundation.Vec3{Z: 1}}, {Normal: foundation.Vec3{Z: 1}},
		{Normal: foundation.Vec3{Z: 1}}, {Normal: foundation.Vec3{Z: 1}}, {Normal: foundation.Vec3{Z: 1}},
	}
	box := foundation.Bounds3{Min: foundation.Vec3{X: -maxFloat, Y: -maxFloat, Z: 1}, Max: foundation.Vec3{X: maxFloat, Y: maxFloat, Z: 1}}
	f, err := interest.NewFrustum(box, planes)
	if err != nil {
		t.Fatal(err)
	}
	xyBox := foundation.Bounds{Min: foundation.Vec2{X: -maxFloat, Y: -maxFloat}, Max: foundation.Vec2{X: maxFloat, Y: maxFloat}}
	r, ok, err := f.SliceXY(1, xyBox)
	if err != nil || !ok || !r.Bounds().Valid() || !r.Contains(xyBox.Max) || r.Contains(foundation.Vec2{X: math.Nextafter(maxFloat, 0), Y: maxFloat}) {
		t.Fatalf("extreme dot product lost its boundary: %+v %v %v", r.Bounds(), ok, err)
	}

	planes[0] = interest.Plane{Normal: foundation.Vec3{X: -3}, Offset: 1}
	f, err = interest.NewFrustum(box, planes)
	if err != nil {
		t.Fatal(err)
	}
	r, ok, err = f.SliceXY(1, sliceWorld)
	floor := 1.0 / 3
	ceil := math.Nextafter(floor, 1)
	if err != nil || !ok || r.Bounds().Max.X != ceil ||
		!r.Contains(foundation.Vec2{X: floor}) || r.Contains(foundation.Vec2{X: ceil}) {
		t.Fatalf("one-third boundary rounded inward or changed membership: %+v %v %v", r.Bounds(), ok, err)
	}
}

func TestVolumeValidationAndEmptyIntersection(t *testing.T) {
	for _, radius := range []float64{-1, math.NaN(), math.Inf(1)} {
		if _, err := interest.NewSphere(foundation.Vec3{}, radius); !errors.Is(err, interest.ErrRegion) {
			t.Fatalf("accepted radius %g: %v", radius, err)
		}
	}
	if _, err := interest.NewSphere(foundation.Vec3{Z: math.Inf(-1)}, 0); !errors.Is(err, interest.ErrRegion) {
		t.Fatalf("accepted nonfinite center: %v", err)
	}
	ball, err := interest.NewSphere(foundation.Vec3{}, 0)
	if err != nil || !ball.Contains(foundation.Vec3{}) {
		t.Fatalf("zero-radius sphere is not closed: %v", err)
	}
	if _, _, err := ball.SliceXY(math.NaN(), sliceWorld); !errors.Is(err, interest.ErrRegion) {
		t.Fatalf("invalid slice height: %v", err)
	}
	badBounds := foundation.Bounds{Min: sliceWorld.Max, Max: sliceWorld.Min}
	if _, _, err := ball.SliceXY(0, badBounds); !errors.Is(err, interest.ErrRegion) {
		t.Fatalf("invalid XY clipping: %v", err)
	}
	for _, invalid := range []interest.Plane{
		{},
		{Normal: foundation.Vec3{Y: math.Inf(1)}},
		{Normal: foundation.Vec3{Z: 1}, Offset: math.NaN()},
	} {
		planes := viewPlanes()
		planes[0] = invalid
		if _, err := interest.NewFrustum(viewBounds(), planes); !errors.Is(err, interest.ErrRegion) {
			t.Fatalf("accepted malformed plane %+v: %v", invalid, err)
		}
	}
	box := viewBounds()
	box.Min.Z = math.Inf(-1)
	if _, err := interest.NewFrustum(box, viewPlanes()); !errors.Is(err, interest.ErrRegion) {
		t.Fatalf("nonfinite frustum AABB: %v", err)
	}
	planes := viewPlanes()
	planes[0] = interest.Plane{Normal: foundation.Vec3{X: 1}, Offset: -10}
	empty, err := interest.NewFrustum(viewBounds(), planes)
	if err != nil {
		t.Fatal(err)
	}
	if r, ok, err := empty.SliceXY(2, sliceWorld); err != nil || ok || r.Valid() {
		t.Fatalf("contradictory clip must produce an empty slice: %v %v %v", r, ok, err)
	}
	if _, _, err := empty.SliceXY(math.Inf(1), sliceWorld); !errors.Is(err, interest.ErrRegion) {
		t.Fatalf("nonfinite frustum slice height: %v", err)
	}
	if _, _, err := (interest.Frustum{}).SliceXY(0, sliceWorld); !errors.Is(err, interest.ErrRegion) {
		t.Fatalf("invalid zero-value frustum: %v", err)
	}
}
