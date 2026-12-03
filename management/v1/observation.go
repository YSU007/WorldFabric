package v1

import (
	"fmt"
	"time"

	"distributed_world_engine/engine/foundation"
)

func ObservedEventTypes() []string {
	return []string{"observed.enter", "observed.leave", "observed.spatial.changed", "observed.authority.changed"}
}

type Delta struct {
	Tick          *foundation.TickID  `json:"tick,string,omitempty"`
	SimTimeNS     *foundation.SimTime `json:"simTimeNs,string,omitempty"`
	Upsert        []Entity            `json:"upsert"`
	Remove        []string            `json:"remove"`
	TotalEntities *int                `json:"totalEntities,omitempty"`
	Partial       bool                `json:"partial"`
	SampledAt     time.Time           `json:"sampledAt"`
	Events        []Event             `json:"events,omitempty"`
}

type Frame struct {
	Type     string    `json:"type"`
	StreamID string    `json:"streamId"`
	Sequence uint64    `json:"sequence,string"`
	Base     uint64    `json:"base,string,omitempty"`
	Snapshot *Snapshot `json:"snapshot,omitempty"`
	Delta    *Delta    `json:"delta,omitempty"`
	Failure  *Failure  `json:"failure,omitempty"`
}

// Compare computes a viewport delta from two sequential snapshots of the same
// scope. The caller owns eventSequence for the lifetime of its stream.
func Compare(before, after Snapshot, streamID string, eventSequence *uint64) Delta {
	d := Delta{
		Tick: after.Tick, SimTimeNS: after.SimTimeNS, TotalEntities: after.TotalEntities, SampledAt: after.SampledAt,
		Upsert: []Entity{}, Remove: []string{}, Partial: after.Next != 0,
	}
	emit := func(kind string, e Entity, payload any) {
		*eventSequence += 1
		d.Events = append(d.Events, Event{
			SchemaVersion: Version, ID: fmt.Sprintf("%s:%d", streamID, *eventSequence),
			Type: kind, WorldID: after.WorldID, SpaceID: after.SpaceID,
			SourceID: after.InstanceID, Sequence: *eventSequence, Timestamp: after.SampledAt,
			EntityID: e.ID, CellID: e.SpatialCell, WorkerID: e.AuthorityWorker, Epoch: e.Epoch, Payload: payload,
		})
	}
	old := make(map[foundation.EntityID]Entity, len(before.Entities))
	for _, e := range before.Entities {
		old[e.ID] = e
	}
	for _, e := range after.Entities {
		prev, existed := old[e.ID]
		delete(old, e.ID)
		if !existed {
			d.Upsert = append(d.Upsert, e)
			emit("observed.enter", e, e)
			continue
		}
		if !sameEntity(e, prev) {
			d.Upsert = append(d.Upsert, e)
		}
		if e.Epoch != prev.Epoch || e.AuthorityCell != prev.AuthorityCell || e.AuthorityWorker != prev.AuthorityWorker {
			emit("observed.authority.changed", e, struct {
				Previous Entity `json:"previous"`
				Current  Entity `json:"current"`
			}{prev, e})
		}
		if e.SpatialCell != prev.SpatialCell {
			emit("observed.spatial.changed", e, map[string]foundation.CellID{"from": prev.SpatialCell, "to": e.SpatialCell})
		}
	}
	for _, e := range before.Entities {
		if _, removed := old[e.ID]; removed {
			d.Remove = append(d.Remove, fmt.Sprint(e.ID))
			emit("observed.leave", e, e)
		}
	}
	return d
}

func sameEntity(a, b Entity) bool {
	if (a.Velocity == nil) != (b.Velocity == nil) {
		return false
	}
	if a.Velocity != nil && *a.Velocity != *b.Velocity {
		return false
	}
	a.Velocity, b.Velocity = nil, nil
	return a == b
}
