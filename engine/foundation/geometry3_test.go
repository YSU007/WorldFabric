package foundation

import (
	"math"
	"testing"
)

func TestClosedBounds3(t *testing.T) {
	b := Bounds3{Min: Vec3{X: -2, Y: -1, Z: 4}, Max: Vec3{X: 2, Y: 1, Z: 4}}
	if !b.Valid() || !b.Contains(b.Min) || !b.Contains(b.Max) || b.Contains(Vec3{Z: math.Nextafter(4, 5)}) {
		t.Fatalf("wrong closed bounds at equal Z: %+v", b)
	}
	for _, v := range []Vec3{{X: math.NaN()}, {Y: math.Inf(1)}, {Z: math.Inf(-1)}} {
		if v.Valid() || b.Contains(v) || (Bounds3{Min: v, Max: b.Max}).Valid() {
			t.Fatalf("accepted nonfinite geometry: %+v", v)
		}
	}
	inverted := Bounds3{Min: b.Max, Max: b.Min}
	if inverted.Valid() || inverted.Contains(Vec3{Z: 4}) {
		t.Fatal("inverted 3D bounds accepted")
	}
}
