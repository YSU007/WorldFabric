// Package profile defines shared runtime contracts for game policies.
package profile

import (
	"context"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/simulation"
)

// Runtime provides profiles with commands and public views independently of
// the placement of their authoritative entities. View and Query return detached
// public state that callers may retain. Query returns one view per matching ID.
type Runtime interface {
	Spawn(context.Context, entity.Spec) (foundation.EntityID, error)
	Apply(context.Context, string, entity.Command) error
	View(context.Context, foundation.EntityID) (entity.View, error)
	Query(context.Context, interest.Region) ([]entity.View, error)
	Schedule(context.Context, string, time.Time, entity.Command) error
	Advance(context.Context) error
}

// GuardedVelocityRuntime can evaluate a trusted profile's component
// condition and velocity update from the same authoritative record. A false
// return with no error means the profile should use its regular input path.
type GuardedVelocityRuntime interface {
	ApplyGuardedVelocity(context.Context, string, entity.Command, entity.PublicUintCondition) (bool, error)
}

// SystemRuntime gives a trusted controller the authoritative revision and
// a conditional, receipt-free velocity update.
type SystemRuntime interface {
	SystemView(context.Context, foundation.EntityID) (entity.View, foundation.Version, error)
	ApplySystem(context.Context, entity.Command) error
}

// PlanRuntime supports atomic component patch and grouped timer replacement.
type PlanRuntime interface {
	Runtime
	SubmitPlan(context.Context, simulation.Plan) error
}
