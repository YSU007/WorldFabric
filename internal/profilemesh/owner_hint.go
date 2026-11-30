package profilemesh

import (
	"context"
	"slices"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

const (
	ownerHintSlots       = 1024
	ownerHintAge         = time.Second
	guardedStickyHintAge = 30 * time.Second
)

type ownerHint struct {
	entity   foundation.EntityID
	endpoint int
	readAt   time.Time
}

// The cache retains at most one hint per slot. Collisions use the normal
// endpoint order. Only indexes into the configured endpoint list are stored.
type ownerHintCache [ownerHintSlots]atomic.Pointer[ownerHint]

func (r *Runtime) rememberOwner(id foundation.EntityID, endpoint string) int {
	index := slices.Index(r.endpoints, endpoint)
	slot := &r.ownerHints[id%ownerHintSlots]
	if index >= 0 {
		slot.Store(&ownerHint{entity: id, endpoint: index, readAt: time.Now()})
	} else if previous := slot.Load(); previous != nil && previous.entity == id {
		// A successful view from an older peer may carry no hint.
		slot.CompareAndSwap(previous, nil)
	}
	return index
}

func (r *Runtime) preferredOwner(id foundation.EntityID) int {
	endpoint, _ := r.cachedOwner(id)
	return endpoint
}

func (r *Runtime) cachedOwner(id foundation.EntityID) (int, bool) {
	return r.ownerHintWithAge(id, ownerHintAge)
}

func (r *Runtime) cachedGuardedOwner(id foundation.EntityID) (int, bool) {
	if r.stickyGuardRouteHint {
		// An older hint only selects the first endpoint. The authenticated
		// write still checks live authority and can explicitly reject it.
		return r.ownerHintWithAge(id, guardedStickyHintAge)
	}
	return r.cachedOwner(id)
}

func (r *Runtime) ownerHintWithAge(id foundation.EntityID, limit time.Duration) (int, bool) {
	if r.ownerHints != nil {
		hint := r.ownerHints[id%ownerHintSlots].Load()
		if hint != nil && hint.entity == id && time.Since(hint.readAt) <= limit {
			return hint.endpoint, true
		}
	}
	return 0, false
}

type guardedVelocityRoute struct {
	endpoint int
	relay    bool
}

// A current owner outside the ingress configuration is never dialed by the
// client. The configured Worker that supplied the hint can resolve it locally.
func (r *Runtime) refreshGuardedOwner(ctx context.Context, id foundation.EntityID) (guardedVelocityRoute, error) {
	route := guardedVelocityRoute{endpoint: -1}
	err := r.eachEndpoint(ctx, 0, func(endpoint string) error {
		view, owner, err := mesh.ReadEntityView(ctx, r.guardClient, endpoint, r.internal, id)
		if err != nil {
			return err
		}
		if view.ID != id || (owner != "" && !mesh.ValidEndpoint(owner)) {
			return ErrUnavailable
		}
		route.endpoint = r.rememberOwner(id, owner)
		if route.endpoint < 0 && owner != "" {
			route.endpoint = slices.Index(r.endpoints, endpoint)
			route.relay = true
		}
		return nil
	})
	return route, err
}
