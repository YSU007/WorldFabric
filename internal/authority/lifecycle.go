package authority

import (
	"context"
	"errors"
	"strings"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/telemetry"
	"distributed_world_engine/protocol/mesh"
)

// EnableLifecycleEvents opts this store into best-effort diagnostic collection.
// Changes are published only after the transaction acknowledges the write.
func (s *Store) EnableLifecycleEvents() *runtimeevents.Journal {
	if events := s.lifecycle.Load(); events != nil {
		return events
	}
	events := new(runtimeevents.Journal)
	if s.lifecycle.CompareAndSwap(nil, events) {
		return events
	}
	return s.lifecycle.Load()
}

func (s *Store) LifecycleEvents() *runtimeevents.Journal {
	return s.lifecycle.Load()
}

// HandoffOutcomeCounts reports terminal writes acknowledged by this store since
// startup. Replayed operations and uncertain transaction replies are excluded.
func (s *Store) HandoffOutcomeCounts() (committed, aborted uint64) {
	return s.handoffCommitted.Load(), s.handoffAborted.Load()
}

func (s *Store) recordHandoffOutcome(stage Stage, count uint64) {
	if count > 0 {
		switch stage {
		case Committed:
			s.handoffCommitted.Add(count)
		case Aborted:
			s.handoffAborted.Add(count)
		}
	}
}

func (s *Store) acknowledgeHandoff(ctx context.Context, actor mesh.Identity, r Record) {
	if r.Migration == nil {
		return
	}
	s.recordHandoffOutcome(r.Migration.Stage, 1)
	if events := s.lifecycle.Load(); events != nil {
		publishHandoff(ctx, events, actor, r, r.Revision)
		if m := r.Migration; m.Stage == Committed && m.Key != nil {
			s.publishClientCommand(ctx, runtimeevents.CommandCommitted, actor.Node, r, m.Key.ID, Applied, m.ID, r.Revision)
		}
	}
}

func publishHandoff(ctx context.Context, events *runtimeevents.Journal, actor mesh.Identity, r Record, revision int64) {
	publishHandoffWithRetry(ctx, events, actor, r, revision, "")
}

func publishHandoffWithRetry(ctx context.Context, events *runtimeevents.Journal, actor mesh.Identity, r Record, revision int64, previousID string) {
	m := r.Migration
	e := runtimeevents.Event{
		Type: runtimeevents.HandoffStage,
		At:   time.Now().UTC(), Entity: r.Authority.Entity, Stage: string(m.Stage),
		MigrationID: m.ID, PreviousMigrationID: previousID, AuthorityOnly: m.IsAuthorityOffload(),
		Actor: actor.Node, Owner: r.Authority.Node, Cell: r.Authority.Cell,
		Source: m.Source.Node, Target: m.Target.Node, SourceCell: m.SourceCell, TargetCell: m.TargetCell,
		Epoch: r.Authority.Epoch, Version: r.State.Version, Revision: revision,
	}
	if m.Key != nil {
		e.OperationID = m.Key.ID
	}
	e.TraceID, e.SpanID = telemetry.TraceIdentifiers(ctx)
	events.Publish(e)
}

func lifecycleRecord(kind string, actor foundation.NodeID, r Record) runtimeevents.Event {
	return runtimeevents.Event{
		Type: kind, Entity: r.Authority.Entity,
		Actor: actor, Owner: r.Authority.Node, Cell: r.Authority.Cell,
		Epoch: r.Authority.Epoch, Version: r.State.Version,
	}
}

func publishLifecycleRecord(ctx context.Context, events *runtimeevents.Journal, e runtimeevents.Event, revision int64) {
	e.At, e.Revision = time.Now().UTC(), revision
	e.TraceID, e.SpanID = telemetry.TraceIdentifiers(ctx)
	events.Publish(e)
}

func spatialTransition(actor foundation.NodeID, r Record, before, after foundation.CellID,
	topologyVersion uint64, command *CommandKey, migration string,
) runtimeevents.Event {
	e := lifecycleRecord(runtimeevents.SpatialChanged, actor, r)
	e.Cell, e.AuthorityCell, e.SourceCell, e.TargetCell = after, r.Authority.Cell, before, after
	e.TopologyVersion, e.MigrationID = topologyVersion, migration
	if command != nil {
		e.OperationID = command.ID
	}
	return e
}

const MaxMotionEventEntities = 16

// EnableMotionEntityEvents selects exact durable motion events at startup.
// The filter is immutable during Tick processing.
func (s *Store) EnableMotionEntityEvents(ids []foundation.EntityID) bool {
	if s.LifecycleEvents() == nil || len(ids) == 0 || len(ids) > MaxMotionEventEntities {
		return false
	}
	selected := make(map[foundation.EntityID]struct{}, len(ids))
	for _, id := range ids {
		selected[id] = struct{}{}
	}
	if _, invalid := selected[0]; invalid || len(selected) != len(ids) {
		return false
	}
	return s.motionEventEntities.CompareAndSwap(nil, &selected)
}

func (s *Store) HasMotionEntityEvents() bool {
	return s.motionEventEntities.Load() != nil
}

// observeCommittedMotion runs only after a known-revision motion commit. It
// reuses the fenced Tick geometry and the writer's immutable input records.
func (w *MotionWriter) observeCommittedMotion(ctx context.Context, before, after []Record,
	revision int64, inputs map[foundation.EntityID]MotionVelocityInput,
) {
	journal := w.store.LifecycleEvents()
	if journal == nil || revision <= 0 {
		return
	}
	topology := w.topology
	if selection := w.store.motionEventEntities.Load(); selection != nil {
		w.observeSelectedMotion(ctx, journal, *selection, before, after, revision, inputs)
	}
	if !topology.StickyOwnership || len(topology.Assignments) < 2 {
		return
	}
	cell, _ := topology.authorityAssignment(w.member.Node, w.member.Cell)
	for i, current := range after {
		prior := &before[i].tickBase.record
		if prior.State.Position == current.State.Position {
			continue
		}
		if cell.Cell == "" || !cell.Bounds.Owns(prior.State.Position) {
			cell, _ = topology.spatialAssignmentAt(prior.State.Position)
		}
		if cell.Cell != "" && cell.Bounds.Owns(current.State.Position) {
			continue
		}
		next, placed := topology.spatialAssignmentAt(current.State.Position)
		if cell.Cell == "" || !placed {
			journal.NoteLoss()
			continue
		}
		event := spatialTransition(w.member.Node, current, cell.Cell, next.Cell, topology.Version, nil, "")
		if input, ok := inputs[current.Authority.Entity]; ok {
			event.OperationID = input.Key.ID
		}
		event.PreviousVersion, event.ViewVersion = prior.State.Version, current.State.ViewVersion
		publishLifecycleRecord(ctx, journal, event, revision)
		cell = next
	}
}

func (w *MotionWriter) observeSelectedMotion(ctx context.Context, journal *runtimeevents.Journal,
	selection map[foundation.EntityID]struct{}, before, after []Record, revision int64,
	inputs map[foundation.EntityID]MotionVelocityInput,
) {
	for i, current := range after {
		if _, enabled := selection[current.Authority.Entity]; !enabled {
			continue
		}
		prior := &before[i].tickBase.record
		if current.State.Version == prior.State.Version {
			continue
		}
		event := lifecycleRecord(runtimeevents.EntityChanged, w.member.Node, current)
		event.Reason = "durable_motion"
		event.AuthorityCell, event.Cell = current.Authority.Cell, ""
		if cell, placed := w.topology.spatialAssignmentAt(current.State.Position); placed {
			event.Cell = cell.Cell
		}
		event.PreviousVersion, event.ViewVersion = prior.State.Version, current.State.ViewVersion
		event.TopologyVersion = w.topology.Version
		if input, ok := inputs[current.Authority.Entity]; ok {
			event.OperationID = input.Key.ID
		}
		publishLifecycleRecord(ctx, journal, event, revision)
	}
}

func handoffChanges(actor mesh.Identity, before, after Record, topology topologySnapshot) [2]runtimeevents.Event {
	var events [2]runtimeevents.Event
	migration := after.Migration
	stateChanged := before.State.Version != after.State.Version
	moved := before.State.Position != after.State.Position
	if migration == nil || migration.Stage != Committed || (!stateChanged && !moved) {
		return events
	}
	to, toErr := topology.checkActivePlacement(after.Authority.Node, after.Authority.Cell, after.State.Position)
	if stateChanged {
		event := lifecycleRecord(runtimeevents.EntityChanged, actor.Node, after)
		event.Cell, event.AuthorityCell = "", after.Authority.Cell
		if toErr == nil {
			event.Cell = to.Cell
		}
		event.PreviousVersion, event.ViewVersion = before.State.Version, after.State.ViewVersion
		event.TopologyVersion, event.MigrationID = topology.Version, migration.ID
		if migration.Key != nil {
			event.OperationID = migration.Key.ID
		}
		events[0] = event
	}
	if moved && toErr == nil && to.Cell != "" {
		from, err := topology.checkActivePlacement(before.Authority.Node, before.Authority.Cell, before.State.Position)
		if err == nil && from.Cell != "" && from.Cell != to.Cell {
			events[1] = spatialTransition(actor.Node, after, from.Cell, to.Cell, topology.Version, migration.Key, migration.ID)
		}
	}
	return events
}

func collectHandoffChanges(events []runtimeevents.Event, cohortSize int, actor mesh.Identity, before, after Record,
	topology topologySnapshot,
) []runtimeevents.Event {
	for _, event := range handoffChanges(actor, before, after, topology) {
		if event.Type == "" {
			continue
		}
		if events == nil {
			events = make([]runtimeevents.Event, 0, cohortSize*2)
		}
		events = append(events, event)
	}
	return events
}

func (s *Store) noteLifecycleResult(err error) {
	if events := s.lifecycle.Load(); events != nil && errors.Is(err, authoritykv.ErrResultUnknown) {
		events.NoteLoss()
	}
}

func (s *Store) observeEntityTransition(ctx context.Context, events *runtimeevents.Journal,
	r Record, applied bool, revision int64, err error,
) {
	if err != nil {
		s.noteLifecycleResult(err)
		return
	}
	if !applied {
		return
	}
	kind := runtimeevents.EntityCreated
	if r.Deleted {
		kind = runtimeevents.EntityDeleted
	}
	publishLifecycleRecord(ctx, events, lifecycleRecord(kind, r.Authority.Node, r), revision)
	if kind == runtimeevents.EntityCreated && len(r.Timers) != 0 {
		for _, timer := range r.Timers {
			event := lifecycleRecord(runtimeevents.TimerScheduled, r.Authority.Node, r)
			publishTimerEvent(ctx, events, event, timer, revision, nil, "")
		}
	}
}

type timerIdentity struct {
	group string
	id    string
}

func (s *Store) observeTimerTransitions(ctx context.Context, actor foundation.NodeID, before []Timer, after Record,
	key *CommandKey, outcome Outcome, migrationID string, revision int64, committed bool, err error,
) {
	events := s.lifecycle.Load()
	if events == nil || sameTimers(before, after.Timers) {
		return
	}
	if err != nil {
		if !after.Deleted {
			s.noteLifecycleResult(err)
		}
		return
	}
	if !committed {
		return
	}
	remaining := make(map[timerIdentity]Timer, len(after.Timers))
	for _, timer := range after.Timers {
		remaining[timerIdentity{timer.Group, timer.ID}] = timer
	}
	for _, timer := range before {
		id := timerIdentity{timer.Group, timer.ID}
		if newTimer, found := remaining[id]; found && sameTimer(timer, newTimer) {
			delete(remaining, id)
			continue
		}
		event := lifecycleRecord(runtimeevents.TimerCancelled, actor, after)
		if key != nil && key.ID == timer.firingID() {
			event.Type = runtimeevents.TimerFired
			if outcome == "" {
				outcome = Applied
			}
			event.Outcome = string(outcome)
		}
		publishTimerEvent(ctx, events, event, timer, revision, key, migrationID)
		if event.Type == runtimeevents.TimerFired && outcome == Skipped {
			// The firing transaction consumed the timer without applying its
			// command. Keep the original settlement event alongside the diagnosis.
			event.Type = runtimeevents.TimerFailed
			event.Reason = "version_conflict"
			publishTimerEvent(ctx, events, event, timer, revision, key, migrationID)
		}
	}
	for _, timer := range after.Timers {
		if _, added := remaining[timerIdentity{timer.Group, timer.ID}]; added {
			event := lifecycleRecord(runtimeevents.TimerScheduled, actor, after)
			publishTimerEvent(ctx, events, event, timer, revision, key, migrationID)
		}
	}
}

func publishTimerEvent(ctx context.Context, events *runtimeevents.Journal, event runtimeevents.Event,
	timer Timer, revision int64, key *CommandKey, migrationID string,
) {
	event.TimerID, event.TimerGroup, event.Deadline = timer.ID, timer.Group, timer.At
	if key != nil {
		BindClientOperation(&event, key.ID)
		if isClientOperation(key.ID) {
			event.OperationScope = runtimeevents.ApplyOperation
		}
	}
	event.MigrationID = migrationID
	publishLifecycleRecord(ctx, events, event, revision)
}

// ClientOperationPrefix is the existing persisted command receipt namespace.
const ClientOperationPrefix = "command:"

const (
	ClientSchedulePrefix = "schedule:"
	ClientPlanPrefix     = "plan:"
)

func isClientOperation(operation string) bool {
	return strings.HasPrefix(operation, ClientOperationPrefix) && len(operation) > len(ClientOperationPrefix)
}

// BindClientOperation keeps internal key matching intact and gives external
// schedule and plan operations their actual client-visible namespace.
func BindClientOperation(event *runtimeevents.Event, key string) {
	event.OperationID = key
	if id, found := strings.CutPrefix(key, ClientSchedulePrefix); found && id != "" {
		event.OperationName, event.OperationScope = id, runtimeevents.ScheduleOperation
	} else if id, found := strings.CutPrefix(key, ClientPlanPrefix); found && id != "" {
		event.OperationName, event.OperationScope = id, runtimeevents.PlanOperation
	}
}

func observesClientReceipt(key string) bool {
	return isClientOperation(key) || strings.HasPrefix(key, ClientSchedulePrefix) || strings.HasPrefix(key, ClientPlanPrefix)
}

func (s *Store) publishClientCommand(ctx context.Context, eventType string, actor foundation.NodeID, r Record, key string,
	outcome Outcome, migrationID string, revision int64,
) {
	events := s.lifecycle.Load()
	if events == nil || !observesClientReceipt(key) {
		return
	}
	if eventType == runtimeevents.CommandCommitted && outcome == "" {
		outcome = Applied
	}
	e := lifecycleRecord(eventType, actor, r)
	e.Outcome, e.MigrationID = string(outcome), migrationID
	BindClientOperation(&e, key)
	publishLifecycleRecord(ctx, events, e, revision)
}
