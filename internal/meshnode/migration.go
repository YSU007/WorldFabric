package meshnode

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/telemetry"
	"distributed_world_engine/protocol/mesh"
)

const handoffTimeout = 3 * time.Second

func unfinished(stage authority.Stage) bool {
	switch stage {
	case authority.Committed, authority.Forwarding, authority.Aborted:
		return false
	default:
		return true
	}
}

func (n *Node) moveAuthority(ctx context.Context, top *meshTopology, current authority.Record, cell foundation.CellID,
	update authority.Update, dueCutoff time.Time, hinted bool,
) (_ authority.Record, handoffErr error) {
	ctx, endHandoff := telemetry.StartEntityWorkerSpan(ctx, "world.handoff", uint64(current.Authority.Entity))
	defer func() { endHandoff(handoffErr) }()
	if existing := current.Migration; existing != nil && unfinished(existing.Stage) {
		return authority.Record{}, authority.ErrFrozen
	}
	target, err := n.targetMember(ctx, top.byCell[cell].Node, "")
	if err != nil {
		if hinted && errors.Is(err, authority.ErrNoMember) {
			return authority.Record{}, errors.Join(errTimerRouteTargetMissing, err)
		}
		return authority.Record{}, err
	}
	id, err := randomID()
	if err != nil {
		return authority.Record{}, err
	}
	request := authority.Migration{
		ID: id, TargetCell: cell, Target: mesh.Identity{Node: target.Node, Incarnation: target.Incarnation},
		Destination: update.State, Key: update.Key, Effect: update.Effect, Timers: update.Timers, GeometryVersion: top.value.EffectiveGeometryVersion(),
	}
	var frozen authority.Record
	if dueCutoff.IsZero() {
		frozen, err = n.store.Begin(ctx, n.identity(), current, request)
	} else if n.config.DurableEventTimerTargetFinalize {
		frozen, err = n.store.BeginDueTimerTargetFinalize(ctx, n.identity(), current, request, dueCutoff, top.revision)
		if err == nil && frozen.Migration != nil && frozen.Migration.Stage == authority.Transferring && frozen.Revision > 0 {
			return n.finalizeDueTimerAtTarget(ctx, frozen, target)
		}
	} else {
		frozen, err = n.store.BeginDueTimerTransfer(ctx, n.identity(), current, request, dueCutoff, top.revision)
	}
	if errors.Is(err, authoritykv.ErrResultUnknown) {
		observed, readErr := n.store.Get(ctx, current.Authority.Entity)
		if readErr != nil || observed.Migration == nil || observed.Migration.ID != id {
			return authority.Record{}, errors.Join(err, readErr)
		}
		frozen, err = observed, nil
	}
	if err != nil {
		return authority.Record{}, err
	}
	return n.driveMigration(ctx, frozen)
}

func (n *Node) driveMigration(ctx context.Context, record authority.Record) (authority.Record, error) {
	m := record.Migration
	if m == nil {
		return record, authority.ErrConflict
	}
	id, entityID := m.ID, record.Authority.Entity
	for record.Migration != nil && record.Migration.ID == id {
		m = record.Migration
		var step authority.Stage
		switch m.Stage {
		case authority.Preparing:
			step = authority.Frozen
		case authority.Frozen:
			step = authority.Transferring
		case authority.Transferring:
			err := n.askReady(ctx, entityID, m)
			if err != nil {
				n.recordHandoffNoticeFailure(ctx, record, runtimeevents.HandoffReadyFailed, "ready", err)
			}
			var advanceErr error
			if err == nil {
				// A Ready ACK permits an attempt, but the canonical stage and
				// both member fences still govern this CAS. Probe on failure,
				// including an ambiguous write, before considering an abort.
				var next authority.Record
				next, advanceErr = n.store.AdvanceFrom(ctx, n.identity(), record, authority.Committing)
				if advanceErr == nil {
					record = next
					continue
				}
			}
			after, readErr := n.store.Get(ctx, entityID)
			if readErr != nil {
				return record, errors.Join(err, advanceErr, readErr)
			}
			if after.Migration == nil || after.Migration.ID != id {
				return after, authority.ErrConflict
			}
			if after.Migration.Stage == authority.Transferring {
				// Compare the durable phase when aborting. A delayed Ready
				// can win the race and must be resolved via the committed row.
				if n.owns(after) && (err != nil || time.Since(m.StartedAt) >= handoffTimeout) {
					aborted, abortErr := n.store.AdvanceFrom(ctx, n.identity(), after, authority.Aborted)
					if abortErr == nil && aborted.Migration != nil && aborted.Migration.Stage == authority.Aborted {
						return aborted, errors.Join(ErrPeerUnavailable, err)
					}
					observed, observeErr := n.store.Get(ctx, entityID)
					if observeErr == nil && observed.Migration != nil && observed.Migration.ID == id &&
						observed.Migration.Stage != authority.Aborted && observed.Migration.Stage != authority.Transferring {
						record = observed
						continue
					}
					return after, errors.Join(ErrPeerUnavailable, err, abortErr, observeErr)
				}
				return after, errors.Join(ErrPeerUnavailable, err)
			}
			record = after
			continue
		case authority.TargetReady:
			step = authority.Committing
		case authority.Committing, authority.Recovering:
			step = authority.Committed
		case authority.Committed, authority.Forwarding:
			if n.workIndex != nil {
				if n.config.EventWorkMarkerDepartures {
					n.workIndex.NoteEventMarkerDeparture(n.member.Node, record)
				} else if n.config.StickyMotionPages && n.config.StickyMotionMarkerDelta {
					n.workIndex.NoteStickyMotionMarkerDeparture(n.member.Node, record)
				}
			}
			n.activateAfterCommit(ctx, record)
			return record, nil
		case authority.Aborted:
			return record, ErrPeerUnavailable
		default:
			return record, authority.ErrConflict
		}
		next, err := n.store.AdvanceFrom(ctx, n.identity(), record, step)
		if errors.Is(err, authority.ErrNoMember) && m.Target == n.identity() &&
			(m.Stage == authority.TargetReady || m.Stage == authority.Committing) {
			// Only the store can prove lease expiration. The recovery CAS
			// must compare absence of the old source and the active target.
			recovering, recoverErr := n.store.AdvanceFrom(ctx, n.identity(), record, authority.Recovering)
			if recoverErr == nil {
				record = recovering
				continue
			}
			err = errors.Join(err, recoverErr)
		}
		if err != nil {
			after, readErr := n.store.Get(ctx, entityID)
			if readErr != nil || after.Migration == nil || after.Migration.ID != id {
				return record, errors.Join(err, readErr)
			}
			if after.Migration.Stage == m.Stage {
				if n.owns(after) && errors.Is(err, authority.ErrNoMember) {
					_, abortErr := n.store.AdvanceFrom(ctx, n.identity(), after, authority.Aborted)
					return after, errors.Join(err, abortErr)
				}
				return record, err
			}
			next = after
		}
		record = next
	}
	return record, authority.ErrConflict
}

func (n *Node) askReady(ctx context.Context, id foundation.EntityID, migration *authority.Migration) error {
	member, err := n.targetMember(ctx, migration.Target.Node, migration.Target.Incarnation)
	if err != nil {
		return err
	}
	attempt, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	notice := mesh.MigrationNotice{Entity: id, MigrationID: migration.ID}
	if migration.IsAuthorityOffload() {
		client := *n.http
		client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		err = mesh.Call(attempt, &client, member.Endpoint, mesh.AuthorityOffloadReadyPath, n.config.Secret, notice, nil)
	} else {
		err = mesh.Call(attempt, n.http, member.Endpoint, "/internal/v2/ready", n.config.Secret, notice, nil)
	}
	if err == nil {
		n.observePeerAck(migration.Target, "handoff.ready")
	}
	return err
}

func (n *Node) recordHandoffNoticeFailure(ctx context.Context, record authority.Record, kind, phase string, err error) {
	journal := n.lifecycleJournal()
	if journal == nil {
		return
	}
	m := record.Migration
	event := runtimeevents.Event{
		Type: kind, At: time.Now().UTC(), Entity: record.Authority.Entity,
		MigrationID: m.ID, AuthorityOnly: m.IsAuthorityOffload(),
		Actor: n.member.Node, Cell: record.Authority.Cell, Epoch: record.Authority.Epoch,
		Source: m.Source.Node, Target: m.Target.Node, SourceCell: m.SourceCell, TargetCell: m.TargetCell,
	}
	if kind == runtimeevents.ActivationFailed {
		event.Stage, event.Revision = string(m.Stage), record.Revision
	}
	var upstream *mesh.HTTPError
	switch {
	case errors.As(err, &upstream):
		event.Reason, event.PeerStatus = phase+"_http_error", upstream.Status
	case errors.Is(err, context.DeadlineExceeded):
		event.Reason = phase + "_timeout"
	case errors.Is(err, context.Canceled):
		event.Reason = phase + "_canceled"
	case errors.Is(err, authority.ErrNoMember):
		event.Reason = phase + "_member_unavailable"
	default:
		event.Reason = phase + "_attempt_failed"
	}
	if m.Key != nil {
		event.OperationID = m.Key.ID
	}
	event.TraceID, event.SpanID = telemetry.TraceIdentifiers(ctx)
	journal.Publish(event)
}

func (n *Node) acceptReady(ctx context.Context, req mesh.MigrationNotice) error {
	return n.acceptMigrationReady(ctx, req, false)
}

func (n *Node) acceptMigrationReady(ctx context.Context, req mesh.MigrationNotice, authorityOnly bool) error {
	if n.store == nil {
		return ErrPersistentMode
	}
	record, err := n.store.Get(ctx, req.Entity)
	if err != nil {
		return err
	}
	top, err := n.currentTopology(ctx)
	if err != nil {
		return err
	}
	local, err := n.activeAssignment(top)
	if err != nil {
		return err
	}
	m := record.Migration
	bounds := local.Bounds
	if top.value.StickyOwnership {
		bounds = top.value.Bounds
	}
	if m == nil || m.IsAuthorityOffload() != authorityOnly || m.IsAuthorityOffload() != top.value.StickyOwnership || m.ID != req.MigrationID || m.Target != n.identity() || m.TargetCell != n.member.Cell ||
		m.GeometryVersion != top.value.EffectiveGeometryVersion() || m.Destination.ID != req.Entity ||
		!bounds.Owns(m.Destination.Position) {
		return authority.ErrConflict
	}
	if _, err := entity.Restore(m.Destination); err != nil {
		return err
	}
	_, err = n.store.AdvanceFrom(ctx, n.identity(), record, authority.TargetReady)
	return err
}

func (n *Node) activateAfterCommit(ctx context.Context, record authority.Record) {
	if n.owns(record) {
		_ = n.installHandoffProjection(ctx, "local_commit", record)
		return
	}
	notice := mesh.MigrationNotice{Entity: record.Authority.Entity, MigrationID: record.Migration.ID}
	attempt, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if n.config.DurableEventTimerActivation && record.Migration.IsTimerTransfer() {
		handled, err := n.callTimerActivation(attempt, record.Authority.Endpoint, notice)
		if handled {
			if err != nil {
				n.recordHandoffNoticeFailure(ctx, record, runtimeevents.ActivationFailed, "timer_activation", err)
			}
			return
		}
	}
	if err := mesh.Call(attempt, n.http, record.Authority.Endpoint, "/internal/v2/activate", n.config.Secret, notice, nil); err != nil {
		n.recordHandoffNoticeFailure(ctx, record, runtimeevents.ActivationFailed, "activation", err)
	}
}

func (n *Node) acceptActivation(ctx context.Context, req mesh.MigrationNotice) error {
	if n.store == nil {
		return ErrPersistentMode
	}
	record, err := n.store.Get(ctx, req.Entity)
	if err != nil {
		return err
	}
	if !n.owns(record) || record.Migration == nil || record.Migration.ID != req.MigrationID || unfinished(record.Migration.Stage) ||
		record.Migration.Stage == authority.Aborted {
		return authority.ErrConflict
	}
	// Forwarding updates a live destination row. Keep that write outside
	// the local motion sample-to-CAS window. A peer can be holding a write
	// stripe while sending activation, so this handler takes no stripe.
	n.motionMu.RLock()
	next, err := n.store.AdvanceFrom(ctx, n.identity(), record, authority.Forwarding)
	n.unlockMotionReader()
	if err != nil {
		return err
	}
	return n.installHandoffProjection(ctx, "activation_notice", next)
}

func (n *Node) installHandoffProjection(ctx context.Context, method string, records ...authority.Record) error {
	journal := n.lifecycleJournal()
	if journal == nil {
		return n.install(records...)
	}
	trace, span := telemetry.TraceIdentifiers(ctx)
	events := make([]runtimeevents.Event, 0, len(records))
	err := n.installObserved(authority.WorkSnapshot{Records: records}, tickPublicationRows{}, func() {
		// The publication lock already protects this local proof. The
		// callback copies only metadata and defers journal writes.
		at := time.Now().UTC()
		for _, record := range records {
			m := record.Migration
			if m == nil || (m.Stage != authority.Committed && m.Stage != authority.Forwarding) ||
				!n.owns(record) || record.Deleted || record.Revision <= 0 {
				continue
			}
			published := n.known[record.Authority.Entity]
			if published.replica == nil || published.replica.Epoch != record.Authority.Epoch || published.revision < record.Revision {
				continue
			}
			event := handoffActivationEvent(record, published, at, method)
			event.TraceID, event.SpanID = trace, span
			events = append(events, event)
		}
	}, nil)
	for _, event := range events {
		journal.Publish(event)
	}
	return err
}

func (n *Node) targetMember(ctx context.Context, node foundation.NodeID, incarnation string) (mesh.Member, error) {
	member, err := n.store.Member(ctx, node)
	if err != nil {
		return mesh.Member{}, err
	}
	if incarnation != "" && member.Incarnation != incarnation {
		return mesh.Member{}, fmt.Errorf("%w: node %s", authority.ErrNoMember, node)
	}
	return member, nil
}
