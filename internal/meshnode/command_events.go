package meshnode

import (
	"context"
	"errors"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/telemetry"
	"distributed_world_engine/protocol/mesh"
)

func (n *Node) recordCommandIngress(ctx context.Context, events *runtimeevents.Journal, id foundation.EntityID,
	key, kind string, cause error,
) {
	trace, span := telemetry.TraceIdentifiers(ctx)
	event := runtimeevents.Event{Type: kind, At: time.Now().UTC(),
		Entity: id, Actor: n.member.Node, TraceID: trace, SpanID: span,
	}
	authority.BindClientOperation(&event, key)
	switch {
	case cause == nil:
		event.Reason = "ingress_validated"
	case errors.Is(cause, entity.ErrVersionConflict):
		event.Reason = "version_conflict"
	case errors.Is(cause, authority.ErrConflict):
		event.Reason = "operation_conflict"
	case errors.Is(cause, authority.ErrNotFound), errors.Is(cause, entity.ErrNotFound):
		event.Reason = "entity_not_found"
	case errors.Is(cause, authority.ErrFenced), errors.Is(cause, authority.ErrStaleRoute), errors.Is(cause, ErrStaleAuthority):
		event.Reason = "authority_fenced"
	case errors.Is(cause, entity.ErrInvalidPublicUint):
		event.Reason = "invalid_public_uint"
	case errors.Is(cause, entity.ErrZeroPublicUint):
		event.Reason = "zero_public_uint"
	case errors.Is(cause, entity.ErrInvalid):
		event.Reason = "invalid_command"
	case errors.Is(cause, ErrTimerCapacity):
		event.Reason = "timer_capacity"
	case errors.Is(cause, authority.ErrFrozen):
		event.Reason = "authority_frozen"
	default:
		// An upstream transport error may follow a successful commit. Only
		// advertise a rejection when this worker observed a known decision.
		events.NoteLoss()
		return
	}
	events.Publish(event)
}

// A queued operation can have a durable acknowledgement even if the
// response is blocked waiting for projection. Report the committed receipt.
func (n *Node) recordTickVelocityCommit(events *runtimeevents.Journal, commit tickVelocityCommit) {
	if commit.revision <= 0 || commit.stateVersion == 0 {
		events.NoteLoss()
		return
	}
	trace, span := telemetry.TraceIdentifiers(commit.request.ctx)
	events.Publish(runtimeevents.Event{Type: runtimeevents.CommandCommitted, At: time.Now().UTC(),
		Entity: commit.owner.Entity, OperationID: commit.request.input.Key.ID, Actor: n.member.Node,
		Owner: commit.owner.Node, Cell: commit.owner.Cell, Epoch: commit.owner.Epoch, Version: commit.stateVersion,
		Revision: commit.revision, Outcome: string(authority.Applied), Reason: "guarded_tick_receipt_confirmed", TraceID: trace, SpanID: span})
}

func authorityRejectionReason(err error) string {
	if !errors.Is(err, authoritykv.ErrResultUnknown) && (errors.Is(err, ErrStaleAuthority) || errors.Is(err, authority.ErrFenced)) {
		return "authority_fenced"
	}
	return ""
}

func (n *Node) recordRoutedAuthorityRejection(ctx context.Context, request mesh.RoutedCommandV2, reason string) {
	event := runtimeevents.Event{Reason: reason}
	if validOperationID(request.Request.ID) {
		event.OperationID = durableCommandPrefix + request.Request.ID
	}
	n.recordAuthorityRejection(ctx, request.Authority, request.Request.Command.Target, event)
}

func (n *Node) recordTimerAuthorityRejection(ctx context.Context, claimed mesh.Authority, request mesh.TimerRequest, reason string) {
	event := runtimeevents.Event{Reason: reason}
	if validOperationID(request.ID) {
		authority.BindClientOperation(&event, timerSchedulePrefix+request.ID)
		event.TimerID = request.ID
	}
	n.recordAuthorityRejection(ctx, claimed, request.Command.Target, event)
}

func (n *Node) recordAuthorityRejection(ctx context.Context, claimed mesh.Authority, target foundation.EntityID, event runtimeevents.Event) {
	journal := n.lifecycleJournal()
	if journal == nil || event.Reason == "" || claimed.Entity == 0 || claimed.Entity != target {
		return
	}
	event.Type, event.At, event.Entity = runtimeevents.AuthorityRejected, time.Now().UTC(), claimed.Entity
	event.Actor, event.OldEpoch, event.SourceCell = n.member.Node, claimed.Epoch, claimed.Cell
	event.TraceID, event.SpanID = telemetry.TraceIdentifiers(ctx)
	journal.Publish(event)
}

func (n *Node) recordCommandReplay(ctx context.Context, current authority.Record, key string) {
	if events := n.store.LifecycleEvents(); events != nil {
		trace, span := telemetry.TraceIdentifiers(ctx)
		event := runtimeevents.Event{
			Type: runtimeevents.CommandReplayed, At: time.Now().UTC(), Entity: current.Authority.Entity,
			Actor: n.member.Node, Owner: current.Authority.Node, Cell: current.Authority.Cell,
			Epoch: current.Authority.Epoch, Version: current.State.Version, TraceID: trace, SpanID: span,
		}
		authority.BindClientOperation(&event, key)
		events.Publish(event)
	}
}

// beginCommandEvidence records ingress for a validated public operation.
// Only known rejections are reported as a decision after dispatch.
func (n *Node) beginCommandEvidence(ctx context.Context, id foundation.EntityID, key string) func(error) {
	telemetry.BindHTTPEntity(ctx, uint64(id))
	events := n.lifecycleJournal()
	if events == nil {
		return func(error) {}
	}
	n.recordCommandIngress(ctx, events, id, key, runtimeevents.CommandAccepted, nil)
	return func(err error) {
		if err != nil && !errors.Is(err, authoritykv.ErrResultUnknown) {
			n.recordCommandIngress(ctx, events, id, key, runtimeevents.CommandRejected, err)
		}
	}
}
