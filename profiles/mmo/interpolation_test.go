package mmo

import (
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
)

func TestInterpolationClampsAndRejectsStaleFrames(t *testing.T) {
	var interpolation Interpolator
	start := time.Unix(100, 0)
	if _, found := interpolation.PositionAt(start); found {
		t.Fatal("empty interpolation returned a position")
	}
	first := PositionSample{At: start, Position: foundation.Vec2{X: -4, Y: 2}, Version: 5}
	latest := PositionSample{At: start.Add(time.Second), Position: foundation.Vec2{X: 8, Y: 6}, Version: 6}
	if !interpolation.Push(first) || !interpolation.Push(latest) {
		t.Fatal("valid samples rejected")
	}
	if interpolation.Push(PositionSample{At: latest.At.Add(time.Second), Version: first.Version}) ||
		interpolation.Push(PositionSample{At: first.At, Version: latest.Version + 1}) {
		t.Fatal("out-of-order samples accepted")
	}
	for _, tc := range []struct {
		at   time.Time
		want foundation.Vec2
	}{
		{start.Add(-time.Second), first.Position},
		{start.Add(500 * time.Millisecond), foundation.Vec2{X: 2, Y: 4}},
		{latest.At.Add(time.Second), latest.Position},
	} {
		if got, ok := interpolation.PositionAt(tc.at); !ok || got != tc.want {
			t.Fatalf("interpolated %v, want %v", got, tc.want)
		}
	}
}
