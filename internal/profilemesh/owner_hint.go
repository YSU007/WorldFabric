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
	ownerHintSlots = 1024
	ownerHintAge   = time.Second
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
	if r.ownerHints != nil {
		hint := r.ownerHints[id%ownerHintSlots].Load()
		if hint != nil && hint.entity == id && time.Since(hint.readAt) <= ownerHintAge {
			return hint.endpoint, true
		}
	}
	return 0, false
}

// refreshGuardedOwner returns the current view's hint, or an empty string
// for a response without a hint. Callers must match it to a configured endpoint
// before using it for a guarded command.
func (r *Runtime) refreshGuardedOwner(ctx context.Context, id foundation.EntityID) (string, error) {
	var current string
	err := r.eachEndpoint(ctx, 0, func(endpoint string) error {
		view, owner, err := mesh.ReadEntityView(ctx, r.guardClient, endpoint, r.internal, id)
		if err != nil {
			return err
		}
		if view.ID != id || (owner != "" && !mesh.ValidEndpoint(owner)) {
			return ErrUnavailable
		}
		current = owner
		return nil
	})
	return current, err
}
