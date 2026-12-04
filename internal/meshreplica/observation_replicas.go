package meshreplica

import (
	"context"

	"distributed_world_engine/engine/foundation"
)

type ReplicaTransitionKind uint8

const (
	ReplicaCreated ReplicaTransitionKind = iota + 1
	ReplicaUpdated
	ReplicaRemoved
)

type ReplicaTransition struct {
	Kind     ReplicaTransitionKind
	Source   RegionSource
	LeaseID  string
	EntityID foundation.EntityID
	Replica  ReplicaRevision
}

type ReplicaRevision struct {
	Owner   foundation.CellID
	Epoch   foundation.Epoch
	Version foundation.Version
}

// CaptureReplicas sets a bounded diagnostic sink before the cache is shared.
// The sink receives changes to held replicas after at least one successful
// observation commit. No events are produced from rejected candidate pulls.
func (c *ObservationCache) CaptureReplicas(selected []foundation.EntityID, sink func(context.Context, ReplicaTransition)) {
	c.replicaEntities, c.onReplica = selected, sink
}

func (c *ObservationCache) publishReplicas(ctx context.Context, region *retainedRegion) {
	if region.leaseID == "" {
		return
	}
	c.cache.mu.Lock()
	view := region.entry.view
	c.cache.mu.Unlock()
	if view == nil {
		return
	}
	for _, id := range c.replicaEntities {
		previous, held := region.reported[id]
		replica, current := view.views[id]
		switch {
		case !current && held:
			delete(region.reported, id)
			c.publishReplica(ctx, region, ReplicaRemoved, id, previous)
		case current:
			next := ReplicaRevision{Owner: replica.Owner, Epoch: replica.Epoch, Version: replica.View.Version}
			if held && previous == next {
				continue
			}
			kind := ReplicaCreated
			if held {
				kind = ReplicaUpdated
			}
			if region.reported == nil {
				region.reported = make(map[foundation.EntityID]ReplicaRevision)
			}
			region.reported[id] = next
			c.publishReplica(ctx, region, kind, id, next)
		}
	}
}

func (c *ObservationCache) publishReplica(ctx context.Context, region *retainedRegion, kind ReplicaTransitionKind,
	id foundation.EntityID, replica ReplicaRevision,
) {
	c.onReplica(ctx, ReplicaTransition{Kind: kind, Source: region.source, LeaseID: region.leaseID,
		EntityID: id, Replica: replica})
}
