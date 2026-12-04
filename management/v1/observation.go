package v1

import (
	"fmt"
	"time"

	"distributed_world_engine/engine/foundation"
)

func ObservedEventTypes() []string {
	return []string{"observed.enter", "observed.leave", "observed.spatial.changed", "observed.authority.changed"}
}

// EntityMotion replaces only the position and versions of an existing
// entity in a negotiated Studio viewport delta. IDs and versions stay strings.
type EntityMotion struct {
	ID          foundation.EntityID `json:"id,string"`
	Position    foundation.Vec2     `json:"position"`
	Version     foundation.Version  `json:"version,string,omitempty"`
	ViewVersion foundation.Version  `json:"viewVersion,string"`
}

type Delta struct {
	Tick           *foundation.TickID  `json:"tick,string,omitempty"`
	SimTimeNS      *foundation.SimTime `json:"simTimeNs,string,omitempty"`
	Upsert         []Entity            `json:"upsert"`
	Moves          []EntityMotion      `json:"moves,omitempty"`
	Remove         []string            `json:"remove"`
	TotalEntities  *int                `json:"totalEntities,omitempty"`
	Partial        bool                `json:"partial"`
	SampledAt      time.Time           `json:"sampledAt"`
	Events         []Event             `json:"events,omitempty"`
	DerivedDropped uint32              `json:"derivedDropped,omitempty"`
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
	return CompareWithEventLimit(before, after, streamID, eventSequence, 0)
}

// CompareWithEventLimit preserves full state reconciliation even if the
// viewport generates more sample-derived events than a client can retain.
func CompareWithEventLimit(before, after Snapshot, streamID string, eventSequence *uint64, eventLimit int) Delta {
	return compare(before, after, streamID, eventSequence, eventLimit, false)
}

// CompareWithMotion encodes projection-only movement compactly. Any change
// outside position and its versions remains a full upsert.
func CompareWithMotion(before, after Snapshot, streamID string, eventSequence *uint64, eventLimit int) Delta {
	return compare(before, after, streamID, eventSequence, eventLimit, true)
}

func compare(before, after Snapshot, streamID string, eventSequence *uint64, eventLimit int, compactMotion bool) Delta {
	d := Delta{
		Tick: after.Tick, SimTimeNS: after.SimTimeNS, TotalEntities: after.TotalEntities, SampledAt: after.SampledAt,
		Upsert: []Entity{}, Remove: []string{}, Partial: after.Next != 0,
	}
	emit := func(kind string, e Entity, payload any) {
		if eventLimit > 0 && len(d.Events) == eventLimit {
			d.DerivedDropped++
			return
		}
		*eventSequence += 1
		d.Events = append(d.Events, Event{
			SchemaVersion: Version, ID: fmt.Sprintf("%s:%d", streamID, *eventSequence),
			Type: kind, EventOrigin: DerivedObservation, EventClass: EventClassObservation, InstanceID: after.InstanceID, WorldID: after.WorldID, SpaceID: after.SpaceID,
			SourceID: after.InstanceID, SourceGeneration: streamID, Sequence: *eventSequence, Timestamp: after.SampledAt,
			EntityID: e.ID, CellID: e.SpatialCell, WorkerID: e.AuthorityWorker, Epoch: e.Epoch,
			StateVersion: e.Version, TopologyVersion: after.TopologyVersion, LogicalTick: after.Tick, SimTimeNS: after.SimTimeNS,
			Payload: payload,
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
			if compactMotion && motionOnly(e, prev) {
				d.Moves = append(d.Moves, EntityMotion{
					ID: e.ID, Position: e.Position, Version: e.Version, ViewVersion: e.ViewVersion,
				})
			} else {
				d.Upsert = append(d.Upsert, e)
			}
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

func motionOnly(after, before Entity) bool {
	if after.Position == before.Position {
		return false
	}
	before.Position, before.Version, before.ViewVersion = after.Position, after.Version, after.ViewVersion
	return sameEntity(after, before)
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
