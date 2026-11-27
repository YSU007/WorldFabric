package mesh

import (
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

const (
	PendingJoinCreatePath      = "/internal/v3/join/reserve"
	PendingJoinLookupPath      = "/internal/v3/join/lookup"
	PendingJoinClaimPath       = "/internal/v3/join/claim"
	PendingJoinRoutedClaimPath = "/internal/v3/join/routed-claim"
	PendingJoinScope           = "profile-mesh-join"
	JoinExpiredCode            = "join_expired"
)

type JoinGrantState string

const (
	JoinPending JoinGrantState = "pending"
	JoinClaimed JoinGrantState = "claimed"
	JoinExpired JoinGrantState = "expired"
)

// JoinGrant contains the durable lifecycle result. It carries no authority
// proof or claimant credential.
type JoinGrant struct {
	Entity   foundation.EntityID `json:"entity"`
	Deadline time.Time           `json:"deadline"`
	State    JoinGrantState      `json:"state"`
}

func (g JoinGrant) Valid() bool {
	return g.Entity != 0 && !g.Deadline.IsZero() &&
		(g.State == JoinPending || g.State == JoinClaimed || g.State == JoinExpired)
}

type PendingJoinCreateRequest struct {
	ID   string        `json:"id"`
	Spec entity.Spec   `json:"spec"`
	TTL  time.Duration `json:"ttl"`
}

func (r PendingJoinCreateRequest) Validate() error {
	if !validCreationID(r.ID) || r.TTL <= 0 {
		return entity.ErrInvalid
	}
	return r.Spec.Validate()
}

// PendingJoinLookupRequest binds the lookup to the original creation when
// Spec is present. An ID-only lookup is reserved for trusted ingress.
type PendingJoinLookupRequest struct {
	ID   string       `json:"id"`
	Spec *entity.Spec `json:"spec,omitempty"`
}

func (r PendingJoinLookupRequest) Validate() error {
	if !validCreationID(r.ID) {
		return entity.ErrInvalid
	}
	if r.Spec != nil {
		return r.Spec.Validate()
	}
	return nil
}

type PendingJoinLookupResult struct {
	Found bool      `json:"found"`
	Grant JoinGrant `json:"grant"`
}

type PendingJoinClaimRequest struct {
	ID       string              `json:"id"`
	Entity   foundation.EntityID `json:"entity"`
	Claimant string              `json:"claimant"`
}

func (r PendingJoinClaimRequest) Validate() error {
	if !validCreationID(r.ID) || !validCreationID(r.Claimant) || r.Entity == 0 {
		return entity.ErrInvalid
	}
	return nil
}

type RoutedPendingJoinClaim struct {
	Claim     PendingJoinClaimRequest `json:"claim"`
	Authority Authority               `json:"authority"`
	Fencing   string                  `json:"fencing"`
}
