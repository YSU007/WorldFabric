package meshnode

import (
	"slices"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/protocol/mesh"
)

const maxProjectionActivationEvents = 64

// projectionActivationCapture stages metadata from one periodic publication.
// The caller discards it if the replica feed rejects the publication.
type projectionActivationCapture struct {
	events []runtimeevents.Event
	lost   uint64
}

func (c *projectionActivationCapture) observe(record *authority.Record, previous, next knownProjection) {
	if next.replica == nil || (previous.replica != nil && previous.replica.Epoch == next.replica.Epoch) {
		return
	}
	m := record.Migration
	if (m.Stage != authority.Committed && m.Stage != authority.Forwarding) ||
		m.Target != (mesh.Identity{Node: record.Authority.Node, Incarnation: record.Authority.Incarnation}) ||
		m.TargetEpoch != next.replica.Epoch {
		return
	}
	if len(c.events) == maxProjectionActivationEvents {
		c.lost++
		return
	}
	c.events = append(c.events, handoffActivationEvent(*record, next, time.Time{}, "work_reconciliation"))
}

func (c *projectionActivationCapture) confirm(published map[foundation.EntityID]knownProjection) {
	c.events = slices.DeleteFunc(c.events, func(event runtimeevents.Event) bool {
		final := published[event.Entity]
		return final.replica == nil || final.replica.Epoch != event.Epoch || final.revision != event.PublicationRevision
	})
	if len(c.events) > 0 {
		at := time.Now().UTC()
		for i := range c.events {
			c.events[i].At = at
		}
	}
}

func (c *projectionActivationCapture) reset() {
	c.events = c.events[:0]
	c.lost = 0
}

func (c *projectionActivationCapture) publish(journal *runtimeevents.Journal) {
	for _, event := range c.events {
		journal.Publish(event)
	}
	if c.lost > 0 {
		journal.NoteLossCount(c.lost)
	}
}

func handoffActivationEvent(record authority.Record, published knownProjection, at time.Time, method string) runtimeevents.Event {
	m := record.Migration
	event := runtimeevents.Event{
		Type: runtimeevents.ActivationConfirmed, At: at, Entity: record.Authority.Entity,
		MigrationID: m.ID, AuthorityOnly: m.IsAuthorityOffload(),
		Actor: record.Authority.Node, Owner: record.Authority.Node, Cell: record.Authority.Cell,
		Source: m.Source.Node, Target: m.Target.Node, SourceCell: m.SourceCell, TargetCell: m.TargetCell,
		Epoch: record.Authority.Epoch, Revision: record.Revision, PublicationRevision: published.revision,
		ViewVersion: published.replica.View.Version, Reason: method, Stage: string(m.Stage),
	}
	if m.Key != nil {
		event.OperationID = m.Key.ID
	}
	return event
}
