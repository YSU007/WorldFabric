package meshnode

import (
	"context"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/telemetry"
)

// EnableMotionLifecycle enables the local tick acknowledgement summaries.
func (n *Node) EnableMotionLifecycle() bool {
	if n.store == nil || !n.HasLifecycleEvents() || n.config.SimulationMode == simulation.EventDriven || n.config.EventDeadlineWorkIndex {
		return false
	}
	n.motionLifecycle.Store(true)
	return true
}

// EnableMotionEntityEvents opts into exact state-change events for the
// selected durable entities when fixed or hybrid Tick motion commits.
func (n *Node) EnableMotionEntityEvents(ids []foundation.EntityID) bool {
	return n.store != nil && n.config.SimulationMode != simulation.EventDriven &&
		n.store.EnableMotionEntityEvents(ids)
}

func (n *Node) HasMotionEntityEvents() bool {
	return n.store != nil && n.store.HasMotionEntityEvents()
}

func (n *Node) HasMotionLifecycle() bool {
	return n.motionLifecycle.Load()
}

// recordTickMotion runs while the tick owns the motion lock. The deltas only
// include acknowledged same-Cell batch transactions from this tick.
func (n *Node) recordTickMotion(ctx context.Context, beforeBatches, beforeRows uint64) {
	batches := n.load.motionBatches.acknowledged.Load() - beforeBatches
	if batches == 0 {
		return
	}
	rows := n.load.motionBatches.rows.Load() - beforeRows
	trace, span := telemetry.TraceIdentifiers(ctx)
	n.lifecycleJournal().Publish(runtimeevents.Event{Type: runtimeevents.TickMotionCommitted, At: time.Now().UTC(),
		Actor: n.member.Node, Cell: n.member.Cell, MotionBatches: batches, MotionRows: rows, TraceID: trace, SpanID: span})
}

func (n *Node) lifecycleJournal() *runtimeevents.Journal {
	if n.store != nil {
		return n.store.LifecycleEvents()
	}
	if n.space != nil {
		return n.space.LifecycleJournal()
	}
	return nil
}

func (n *Node) recordWorkerEvent(ctx context.Context, events *runtimeevents.Journal, kind, reason string,
	subject foundation.NodeID, changeID string, topologyVersion uint64,
) {
	trace, span := telemetry.TraceIdentifiers(ctx)
	event := runtimeevents.Event{Type: kind, At: time.Now().UTC(), Actor: n.member.Node, Cell: n.member.Cell,
		Reason: reason, Source: subject, CorrelationID: changeID, TopologyVersion: topologyVersion,
		TraceID: trace, SpanID: span,
	}
	if kind == runtimeevents.StandbyTakeover {
		event.Target = n.member.Node
	}
	events.Publish(event)
}

// recordWorkerRecovery marks the first acknowledged reattachment in this
// incarnation. Other entities may still need to recover.
func (n *Node) recordWorkerRecovery(ctx context.Context, before, after authority.Record) {
	journal := n.lifecycleJournal()
	if journal == nil || before.Authority.Incarnation == after.Authority.Incarnation || !n.owns(after) ||
		after.Revision <= before.Revision || n.authorityRecovery.Load() != nil {
		return
	}
	at := time.Now().UTC()
	if !n.authorityRecovery.CompareAndSwap(nil, &at) {
		return
	}
	trace, span := telemetry.TraceIdentifiers(ctx)
	journal.Publish(runtimeevents.Event{Type: runtimeevents.WorkerRecovered, At: at,
		Actor: n.member.Node, Cell: n.member.Cell, Entity: after.Authority.Entity, Epoch: after.Authority.Epoch,
		OldEpoch: before.Authority.Epoch, Revision: after.Revision, Reason: "first_entity_reattached", TraceID: trace, SpanID: span})
}
