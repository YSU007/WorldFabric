package profile

import (
	"context"
	"errors"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

var (
	ErrJoinExpired     = errors.New("pending join has expired")
	ErrJoinUnavailable = errors.New("durable player admission is unavailable")
)

type JoinGrantState string

const (
	JoinPending JoinGrantState = "pending"
	JoinClaimed JoinGrantState = "claimed"
	JoinExpired JoinGrantState = "expired"
)

// JoinGrant is the result of a durable player admission. It contains no
// authorization credential. The storage owner decides the deadline once.
type JoinGrant struct {
	Entity   foundation.EntityID
	Deadline time.Time
	State    JoinGrantState
}

// PlayerSpawnRuntime is the optional immediate admission path for a player.
// It has the same creation contract as Runtime.Spawn.
type PlayerSpawnRuntime interface {
	SpawnPlayer(context.Context, entity.Spec) (foundation.EntityID, error)
}

// PendingJoinRuntime is the optional durable admission capability of a
// profile runtime. A process retries Claim with its original claimant ID.
type PendingJoinRuntime interface {
	CreatePendingJoin(ctx context.Context, id string, spec entity.Spec, ttl time.Duration) (JoinGrant, error)
	ClaimPendingJoin(ctx context.Context, id string, entity foundation.EntityID, claimant string) (JoinGrant, error)
	LookupPendingJoin(ctx context.Context, id string) (JoinGrant, bool, error)
}

// PendingJoinGame prepares an entity without admitting a local player.
// Successful claim admits the player exactly once in the claiming process.
type PendingJoinGame interface {
	CreatePendingJoin(ctx context.Context, id string, request JoinRequest, ttl time.Duration) (JoinGrant, error)
	ClaimPendingJoin(ctx context.Context, id string, entity foundation.EntityID, claimant string) (JoinGrant, error)
	LookupPendingJoin(ctx context.Context, id string) (JoinGrant, bool, error)
}
