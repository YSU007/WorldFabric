package movement

import (
	"math"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

// Constraint decides whether a proposed position segment is blocked. It is
// invoked for moving segments whose destination is owned by the world bounds.
// An implementation shared by workers must be deterministic and safe for
// concurrent calls.
type Constraint interface {
	Blocks(from, to foundation.Vec2) bool
}

// VelocityCommand integrates one step. A world-edge stop or a blocked segment
// clears velocity in place. A nil constraint retains ordinary free movement.
func VelocityCommand(id foundation.EntityID, position, velocity foundation.Vec2, seconds float64, bounds foundation.Bounds, constraint Constraint) entity.Command {
	next := foundation.Vec2{
		X: math.FMA(velocity.X, seconds, position.X),
		Y: math.FMA(velocity.Y, seconds, position.Y),
	}
	if !bounds.Owns(next) || (constraint != nil && next != position && constraint.Blocks(position, next)) {
		return entity.Command{Target: id, Kind: entity.SetVelocity}
	}
	return entity.Command{Target: id, Kind: entity.Move, Vector: next}
}
