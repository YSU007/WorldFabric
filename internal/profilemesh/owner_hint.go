package profilemesh

import (
	"slices"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/foundation"
)

const (
	ownerHintSlots = 1024
	ownerHintAge   = 10 * time.Second
)

type ownerHint struct {
	entity   foundation.EntityID
	endpoint int
	readAt   time.Time
}

// The cache retains at most one hint per slot. Collisions use the normal
// endpoint order. Only indexes into the configured endpoint list are stored.
type ownerHintCache [ownerHintSlots]atomic.Pointer[ownerHint]

func (r *Runtime) rememberOwner(id foundation.EntityID, endpoint string) {
	index := slices.Index(r.endpoints, endpoint)
	slot := &r.ownerHints[id%ownerHintSlots]
	if index >= 0 {
		slot.Store(&ownerHint{entity: id, endpoint: index, readAt: time.Now()})
	} else if previous := slot.Load(); previous != nil && previous.entity == id {
		// A successful view from an older peer may carry no hint.
		slot.CompareAndSwap(previous, nil)
	}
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
