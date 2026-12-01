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
	stickyGuardHintSlots = 16 * 1024
	ownerHintAge         = time.Second
	guardedStickyHintAge = 30 * time.Second
)

type ownerHint struct {
	entity   foundation.EntityID
	endpoint int
	readAt   time.Time
	admitted bool
}

// The cache retains at most one hint per slot. Collisions use the normal
// endpoint order. Only indexes into the configured endpoint list are stored.
type ownerHintCache []atomic.Pointer[ownerHint]

func (cache ownerHintCache) slot(id foundation.EntityID) *atomic.Pointer[ownerHint] {
	return &cache[id%foundation.EntityID(len(cache))]
}

func (r *Runtime) rememberOwner(id foundation.EntityID, endpoint string) *ownerHint {
	index := slices.Index(r.endpoints, endpoint)
	slot := r.ownerHints.slot(id)
	if index >= 0 {
		hint := &ownerHint{entity: id, endpoint: index, readAt: time.Now()}
		slot.Store(hint)
		return hint
	} else if previous := slot.Load(); previous != nil && previous.entity == id {
		// A successful view from an older peer may carry no hint.
		slot.CompareAndSwap(previous, nil)
	}
	return nil
}

func (r *Runtime) rememberAdmittedOwner(id foundation.EntityID, endpoint string) {
	if !r.stickyGuardRouteHint || id == 0 {
		return
	}
	if index := slices.Index(r.endpoints, endpoint); index >= 0 {
		slot := r.ownerHints.slot(id)
		previous := slot.Load()
		if previous == nil || previous.entity != id ||
			(!previous.admitted && time.Since(previous.readAt) > guardedStickyHintAge) {
			slot.CompareAndSwap(previous, &ownerHint{entity: id, endpoint: index, admitted: true})
		}
	}
}

func (r *Runtime) preferredOwner(id foundation.EntityID) int {
	endpoint, _ := r.cachedOwner(id)
	return endpoint
}

func (r *Runtime) cachedOwner(id foundation.EntityID) (int, bool) {
	hint := r.ownerHintWithAge(id, ownerHintAge)
	if hint == nil {
		return 0, false
	}
	return hint.endpoint, true
}

func (r *Runtime) cachedGuardedOwner(id foundation.EntityID) *ownerHint {
	if r.stickyGuardRouteHint {
		slot := r.ownerHints.slot(id)
		hint := slot.Load()
		if hint == nil || hint.entity != id {
			return nil
		}
		// A player can wait longer than the ordinary hint lifetime before the
		// first input. Use its confirmed admission route once; only a successful
		// guarded write renews the usual time-bounded hint.
		if hint.admitted {
			if slot.CompareAndSwap(hint, nil) {
				return hint
			}
			return nil
		}
		// An older hint only selects the first endpoint. The authenticated
		// write still checks live authority and can explicitly reject it.
		if time.Since(hint.readAt) <= guardedStickyHintAge {
			return hint
		}
		return nil
	}
	return r.ownerHintWithAge(id, ownerHintAge)
}

func (r *Runtime) ownerHintWithAge(id foundation.EntityID, limit time.Duration) *ownerHint {
	if r.ownerHints != nil {
		hint := r.ownerHints.slot(id).Load()
		if hint != nil && hint.entity == id && !hint.admitted && time.Since(hint.readAt) <= limit {
			return hint
		}
	}
	return nil
}

type guardedVelocityRoute struct {
	endpoint int
	relay    bool
	hint     *ownerHint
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
		route.hint = r.rememberOwner(id, owner)
		if route.hint != nil {
			route.endpoint = route.hint.endpoint
		} else if owner != "" {
			route.endpoint = slices.Index(r.endpoints, endpoint)
			route.relay = true
		}
		return nil
	})
	return route, err
}
