package movement

import (
	"fmt"
	"math"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

type blockingFunc func(foundation.Vec2, foundation.Vec2) bool

func (f blockingFunc) Blocks(from, to foundation.Vec2) bool { return f(from, to) }

func TestVelocityCommandSweepsOnlyNonzeroInWorldSteps(t *testing.T) {
	const id foundation.EntityID = 16
	pos := foundation.Vec2{X: 1, Y: 2}
	bounds := box(-5, -5, 5, 5)
	stop := entity.Command{Target: id, Kind: entity.SetVelocity}
	next := foundation.Vec2{X: 2, Y: 1}
	moved := entity.Command{Target: id, Kind: entity.Move, Vector: next}

	calls := 0
	block := blockingFunc(func(from, to foundation.Vec2) bool {
		calls++
		if from != pos || to != next {
			t.Fatalf("constraint saw wrong segment: %v to %v", from, to)
		}
		return true
	})
	velocity := foundation.Vec2{X: 2, Y: -2}
	if got := VelocityCommand(id, pos, velocity, 0.5, bounds, block); !sameMove(got, stop) || calls != 1 {
		t.Fatalf("blocked command = %+v after %d calls", got, calls)
	}
	if got := VelocityCommand(id, pos, velocity, 0.5, bounds, nil); !sameMove(got, moved) {
		t.Fatalf("unconstrained movement changed: %+v", got)
	}
	if got := VelocityCommand(id, pos, velocity, 0.5, bounds, blockingFunc(func(foundation.Vec2, foundation.Vec2) bool { return false })); !sameMove(got, moved) {
		t.Fatalf("allowed movement changed: %+v", got)
	}
	for _, noMove := range []foundation.Vec2{{}, {X: math.SmallestNonzeroFloat64}} {
		stationary := entity.Command{Target: id, Kind: entity.Move, Vector: pos}
		if got := VelocityCommand(id, pos, noMove, 1, bounds, block); !sameMove(got, stationary) || calls != 1 {
			t.Fatalf("unchanged step swept a segment: %+v after %d calls", got, calls)
		}
	}
	boundary := foundation.Vec2{X: 4}
	if got := VelocityCommand(id, pos, boundary, 1, bounds, block); !sameMove(got, stop) || calls != 1 {
		t.Fatalf("world edge did not stop before calling the constraint: %+v after %d calls", got, calls)
	}
}

func TestVelocityCommandRetainsFusedArithmetic(t *testing.T) {
	const max = math.MaxFloat64
	position := foundation.Vec2{X: -max}
	velocity := foundation.Vec2{X: max}
	got := VelocityCommand(1, position, velocity, 1.5, box(-max, -1, max, 1), nil)
	if got.Kind != entity.Move || got.Vector != (foundation.Vec2{X: max / 2}) {
		t.Fatalf("lost fused multiply-add movement: %+v", got)
	}
}

func sameMove(a, b entity.Command) bool {
	return a.Target == b.Target && a.Kind == b.Kind && a.Vector == b.Vector
}

var velocityCommandSink entity.Command

func BenchmarkVelocityCommand(b *testing.B) {
	world := box(-64, -64, 64, 64)
	blockers := make([]foundation.Bounds, MaxBarriers)
	for i := range blockers {
		x, y := float64(i%16)*4-32, float64(i/16)*4-32
		blockers[i] = box(x, y, x+1.25, y+1.25)
	}
	// Short segments follow alternating horizontal and vertical gaps in
	// the same 16-column layout. All cases receive the same 64 queries.
	var positions [64]foundation.Vec2
	for i := range positions {
		x, y := float64(i%16)*4-32, float64(i/16*5)*4-32
		positions[i] = foundation.Vec2{X: x + 0.25, Y: y + 2.5}
		if i%2 != 0 {
			positions[i] = foundation.Vec2{X: x + 2.5, Y: y + 0.25}
		}
	}
	velocity := foundation.Vec2{X: 6, Y: 4}
	for _, count := range []int{0, 16, MaxBarriers} {
		b.Run(fmt.Sprintf("barriers=%d", count), func(b *testing.B) {
			var constraint Constraint
			if count > 0 {
				var err error
				constraint, err = NewBarriers(world, blockers[:count])
				if err != nil {
					b.Fatal(err)
				}
			}
			for _, position := range positions {
				want := VelocityCommand(1, position, velocity, 0.05, world, nil)
				if got := VelocityCommand(1, position, velocity, 0.05, world, constraint); want.Kind != entity.Move || !sameMove(got, want) {
					b.Fatalf("test segment was not a miss: %+v -> %+v", position, got)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				velocityCommandSink = VelocityCommand(1, positions[i%len(positions)], velocity, 0.05, world, constraint)
			}
		})
	}
}
