package world

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/runtimeevents"
)

type scheduledCommand struct {
	command     entity.Command
	group       string
	operationID string
}

type groupsByName map[string]map[simulation.EventID]struct{}

func (s *Space) Schedule(ctx context.Context, at foundation.SimTime, command entity.Command) (simulation.EventID, error) {
	return s.ScheduleWithOperationID(ctx, at, command, "")
}

// ScheduleWithOperationID associates timer observations with the operation
// that placed the command in the queue. It uses the same scheduling rules.
func (s *Space) ScheduleWithOperationID(ctx context.Context, at foundation.SimTime, command entity.Command, operationID string) (simulation.EventID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := s.checkDeadlineLocked(at, false); err != nil {
		return 0, err
	}
	if err := command.Validate(); err != nil {
		return 0, err
	}
	if s.entities[command.Target] == nil {
		return 0, entity.ErrNotFound
	}
	if command.Moves() && !s.config.Bounds.Owns(command.Vector) {
		return 0, ErrOutOfWorld
	}
	scheduled := scheduledCommand{command: cloneScheduled(command), operationID: s.timerOperationID(operationID)}
	id, err := s.events.Add(at, scheduled)
	if err != nil {
		return 0, err
	}
	s.addPositionedTimersLocked(command.Target, 1)
	s.addPlannedMoveLocked(command)
	if s.lifecycle != nil {
		s.publishTimerLifecycleLocked(runtimeevents.TimerScheduled, simulation.Event[scheduledCommand]{ID: id, At: at, Value: scheduled}, "", "")
	}
	return id, nil
}

// ApplyPlan applies the initial patch and replaces the entity's named timer
// group under one Space lock. start corresponds to logical time zero. Elapsed
// deadlines are queued for the next simulation boundary in deadline order.
// Profile runtimes handle Plan ID replay protection above this boundary.
func (s *Space) ApplyPlan(ctx context.Context, start time.Time, plan simulation.Plan) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := plan.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	target := plan.Command.Target
	if s.entities[target] == nil {
		return entity.ErrNotFound
	}
	prior := s.timerGroups[target][plan.Group]
	if err := s.events.Preflight(len(plan.Timers), len(prior)); err != nil {
		return err
	}

	start = start.UTC()
	pending := make([]simulation.Event[scheduledCommand], 0, len(plan.Timers))
	group := strings.Clone(plan.Group)
	operationID := s.timerOperationID(plan.ID)
	for i, timer := range plan.Timers {
		delta := timer.At.Sub(start)
		at := foundation.SimTime(delta)
		if !start.Add(delta).Equal(timer.At) {
			return fmt.Errorf("timer %d: %w", i, simulation.ErrDeadline)
		}
		if err := s.checkDeadlineLocked(at, true); err != nil {
			return fmt.Errorf("timer %d: %w", i, err)
		}
		if timer.Command.Moves() && !s.config.Bounds.Owns(timer.Command.Vector) {
			return fmt.Errorf("timer %d: %w", i, ErrOutOfWorld)
		}
		pending = append(pending, simulation.Event[scheduledCommand]{
			At: at, Value: scheduledCommand{command: cloneScheduled(timer.Command), group: group, operationID: operationID},
		})
	}
	if err := s.applyLocked(plan.Command); err != nil {
		return err
	}

	s.cancelGroupLocked(target, group, operationID)
	if len(pending) == 0 {
		return nil
	}
	if s.timerGroups[target] == nil {
		s.timerGroups[target] = make(groupsByName)
	}
	ids := make(map[simulation.EventID]struct{}, len(pending))
	for _, event := range pending {
		id, err := s.events.Add(event.At, event.Value)
		if err != nil {
			panic("timer capacity or deadline changed after preflight under the Space lock")
		}
		ids[id] = struct{}{}
		s.addPlannedMoveLocked(event.Value.command)
		if s.lifecycle != nil {
			event.ID = id
			s.publishTimerLifecycleLocked(runtimeevents.TimerScheduled, event, "", "")
		}
	}
	s.timerGroups[target][group] = ids
	s.addPositionedTimersLocked(target, uint64(len(ids)))
	return nil
}

func (s *Space) timerOperationID(id string) string {
	if s.lifecycle == nil || len(id) > 128 || !utf8.ValidString(id) {
		return ""
	}
	return strings.Clone(id)
}

func cloneScheduled(command entity.Command) entity.Command {
	if command.Kind == entity.SetComponent || command.Kind == entity.MoveAndSetComponent {
		command.Component.Data = bytes.Clone(command.Component.Data)
	}
	return command
}

func (s *Space) checkDeadlineLocked(at foundation.SimTime, allowOverdue bool) error {
	if at <= 0 || (!allowOverdue && at <= s.now) {
		return simulation.ErrDeadline
	}
	if s.config.Mode == simulation.FixedTick {
		interval := foundation.SimTime(s.config.TickInterval)
		if at > math.MaxInt64-math.MaxInt64%interval {
			return simulation.ErrDeadline
		}
	}
	return nil
}

func (s *Space) CancelEvent(id simulation.EventID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	event, exists := s.events.Get(id)
	if !exists {
		return false
	}
	s.events.Cancel(id)
	s.removePositionedTimerLocked(event.Value.command.Target)
	s.removePlannedMoveLocked(event.Value.command)
	s.forgetGroupEventLocked(event)
	if s.lifecycle != nil {
		s.publishTimerLifecycleLocked(runtimeevents.TimerCancelled, event, "", "")
	}
	return true
}

func (s *Space) forgetGroupEventLocked(event simulation.Event[scheduledCommand]) {
	target, name := event.Value.command.Target, event.Value.group
	if name == "" {
		return
	}
	groups := s.timerGroups[target]
	ids := groups[name]
	delete(ids, event.ID)
	if len(ids) == 0 {
		s.removeGroupLocked(target, name)
	}
}

func (s *Space) cancelEntityPlansLocked(target foundation.EntityID) {
	for name := range s.timerGroups[target] {
		s.cancelGroupLocked(target, name, "")
	}
}

func (s *Space) cancelGroupLocked(target foundation.EntityID, name, replacingOperationID string) {
	for id := range s.timerGroups[target][name] {
		var event simulation.Event[scheduledCommand]
		if s.lifecycle != nil || s.planMoverTiles != nil {
			event, _ = s.events.Get(id)
		}
		if !s.events.Cancel(id) {
			panic("grouped timer absent from queue")
		}
		s.removePositionedTimerLocked(target)
		s.removePlannedMoveLocked(event.Value.command)
		if s.lifecycle != nil {
			s.publishTimerLifecycleLocked(runtimeevents.TimerCancelled, event, "", replacingOperationID)
		}
	}
	s.removeGroupLocked(target, name)
}

func (s *Space) removeGroupLocked(target foundation.EntityID, name string) {
	groups := s.timerGroups[target]
	delete(groups, name)
	if len(groups) == 0 {
		delete(s.timerGroups, target)
	}
}
