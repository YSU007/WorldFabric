package world

import (
	"crypto/rand"
	"encoding/hex"
	"strconv"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/runtimeevents"
)

type spaceLifecycle struct {
	generation      string
	events          runtimeevents.Journal
	nextObserver    atomic.Uint64
	profileCommands atomic.Bool
}

func newSpaceLifecycle() (*spaceLifecycle, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil, err
	}
	return &spaceLifecycle{generation: hex.EncodeToString(id[:])}, nil
}

// LifecycleGeneration identifies this Space's opt-in diagnostic stream.
func (s *Space) LifecycleGeneration() string {
	if s.lifecycle == nil {
		return ""
	}
	return s.lifecycle.generation
}

// LifecycleJournal shares the Space's bounded native event source with its
// host, which can publish events for its own Worker and observer lifecycle.
func (s *Space) LifecycleJournal() *runtimeevents.Journal {
	if s.lifecycle == nil {
		return nil
	}
	return &s.lifecycle.events
}

func (s *Space) ReadLifecycleEvents(after runtimeevents.Cursor, limit int, filter runtimeevents.Filter) runtimeevents.Page {
	if events := s.LifecycleJournal(); events != nil {
		return events.Read(after, limit, filter)
	}
	return runtimeevents.Page{}
}

// EnableProfileCommandEvents registers the in-process admission source with
// this Space and returns its bounded publisher when lifecycle capture is on.
// Receipt decisions happen outside the Space lock and carry occurrence time.
func (s *Space) EnableProfileCommandEvents() func(runtimeevents.Event) {
	if s.lifecycle == nil {
		return nil
	}
	s.lifecycle.profileCommands.Store(true)
	return s.recordProfileCommand
}

func (s *Space) HasProfileCommandEvents() bool {
	return s.lifecycle != nil && s.lifecycle.profileCommands.Load()
}

func (s *Space) recordProfileCommand(event runtimeevents.Event) {
	event.At = time.Now().UTC()
	s.lifecycle.events.Publish(event)
}

func (s *Space) publishLifecycleLocked(event runtimeevents.Event) {
	if s.lifecycle == nil {
		return
	}
	event.At = time.Now().UTC()
	event.HasLogicalTime, event.Tick, event.SimTime = true, s.tick, s.now
	event.TopologyVersion = s.topology.version
	s.lifecycle.events.Publish(event)
}

func (s *Space) publishSpaceLifecycle(kind, reason string) {
	if s.lifecycle == nil {
		return
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	s.publishLifecycleLocked(runtimeevents.Event{Type: kind, Reason: reason})
}

func (s *Space) publishEntityLifecycleLocked(kind string, id foundation.EntityID, p *placement,
	previousCell foundation.CellID, previousEpoch foundation.Epoch,
) {
	s.publishLifecycleLocked(runtimeevents.Event{
		Type: kind, Entity: id, Cell: p.spatialCell.id, AuthorityCell: p.owner,
		Epoch: p.epoch, Version: p.record.Version(), SourceCell: previousCell, OldEpoch: previousEpoch,
	})
}

func (s *Space) publishTimerLifecycleLocked(kind string, timer simulation.Event[scheduledCommand], outcome, correlationID string) {
	event := runtimeevents.Event{
		Type: kind, Entity: timer.Value.command.Target, TimerID: strconv.FormatUint(uint64(timer.ID), 10),
		TimerGroup: timer.Value.group, LogicalDeadline: timer.At, Outcome: outcome,
		OperationID: timer.Value.operationID, CorrelationID: correlationID,
	}
	if event.OperationID != "" {
		event.OperationScope = runtimeevents.ScheduleOperation
		if timer.Value.group != "" {
			event.OperationScope = runtimeevents.PlanOperation
		}
	}
	if p := s.entities[event.Entity]; p != nil {
		event.Cell, event.AuthorityCell = p.spatialCell.id, p.owner
		event.Version, event.Epoch = p.record.Version(), p.epoch
	}
	s.publishLifecycleLocked(event)
}
