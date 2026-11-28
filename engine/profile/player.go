package profile

import (
	"context"
	"errors"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

var (
	ErrInput       = errors.New("invalid profile request")
	ErrDenied      = errors.New("profile action is unavailable for this player")
	ErrConflict    = errors.New("profile operation ID conflicts with prior request")
	ErrCapacity    = errors.New("profile operation capacity exhausted")
	ErrUnavailable = errors.New("profile temporarily unavailable")
)

type JoinRequest struct {
	Name     string          `json:"name"`
	Position foundation.Vec2 `json:"position"`
}

type InputRequest struct {
	ID       string          `json:"id"`
	Velocity foundation.Vec2 `json:"velocity"`
}

type StrikeRequest struct {
	ID     string              `json:"id"`
	Target foundation.EntityID `json:"target"`
}

// PlayerGame is the session-facing contract. Visibility and authoritative
// checks happen in the implementation, and the gateway authenticates actors.
type PlayerGame interface {
	Join(context.Context, JoinRequest) (foundation.EntityID, error)
	Input(context.Context, foundation.EntityID, InputRequest) error
	Strike(context.Context, foundation.EntityID, StrikeRequest) error
	Observe(context.Context, foundation.EntityID, map[foundation.EntityID]struct{}) ([]entity.View, error)
	Leave(context.Context, foundation.EntityID) error
}

type ObservationGame interface {
	ObserveSession(context.Context, foundation.EntityID, map[foundation.EntityID]struct{}, *Observer) ([]entity.View, error)
	ReleaseObservation(context.Context, *Observer)
}
