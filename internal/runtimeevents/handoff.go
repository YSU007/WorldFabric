// Package runtimeevents contains bounded diagnostic streams emitted by the runtime.
package runtimeevents

import (
	"cmp"
	"sync"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/foundation"
)

const (
	Capacity = 512
	MaxPage  = 128
)

const (
	HandoffStage          = "authority.handoff.stage"
	HandoffReadyFailed    = "authority.handoff.ready.failed"
	ActivationConfirmed   = "authority.activation.confirmed"
	ActivationFailed      = "authority.activation.notice.failed"
	Recovered             = "authority.persistence.recovered"
	EntityCreated         = "entity.created"
	EntityDeleted         = "entity.deleted"
	TimerScheduled        = "timer.scheduled"
	TimerCancelled        = "timer.cancelled"
	TimerFired            = "timer.fired"
	CommandAccepted       = "command.accepted"
	CommandCommitted      = "command.committed"
	CommandReplayed       = "command.replayed"
	CommandRejected       = "command.rejected"
	WorkerStarted         = "worker.started"
	WorkerRecovered       = "worker.recovered"
	WorkerStopped         = "worker.stopped"
	WorkerMembershipLost  = "worker.membership.lost"
	StandbyTakeover       = "authority.standby.takeover"
	WorldCreated          = "world.created"
	GeometryPublished     = "topology.geometry.published"
	SpaceStarted          = "space.started"
	SpaceStopped          = "space.stopped"
	EntityChanged         = "entity.state.changed"
	TickMotionCommitted   = "tick.motion.committed"
	SpatialChanged        = "spatial.cell.changed"
	LocalAuthorityChanged = "authority.local.changed"
	AuthorityRejected     = "authority.rejected"
	TimerFailed           = "timer.failed"
	GhostCreated          = "ghost.created"
	GhostUpdated          = "ghost.updated"
	GhostRemoved          = "ghost.removed"
	ObserverCreated       = "observer.created"
	ObserverClosed        = "observer.closed"
	ObserverResynced      = "observer.resynced"
	AOIEntered            = "aoi.enter"
	AOILeft               = "aoi.leave"
)

const (
	ObserverMembershipChanged     = "observer.membership.changed"
	ObserverConfigurationChanged  = "observer.configuration.changed"
	ObserverConfigurationRejected = "observer.configuration.rejected"
	ObserverEnabled               = "observer.enabled"
	ObserverDisabled              = "observer.disabled"
)

// GeometryPublication describes the changes established by one confirmed
// topology publication. Local geometry and staged storage writes have
// different counts; the reader serves the fields known in that runtime.
type GeometryPublication struct {
	PreviousVersion  uint64
	Local            bool
	Sticky           bool
	SpatialChanges   uint64
	AuthorityChanges uint64
	RecordWrites     uint64
}

// ObserverConfigurationTransition carries only accepted Runtime configurations.
type ObserverConfigurationTransition struct {
	Previous, Effective              ObserverConfiguration
	PreviouslyOverridden, Overridden bool
}

type ObserverConfiguration struct {
	Shape                             string
	Radius, Width, Height, Hysteresis float64
	Offset                            foundation.Vec2
	MaxEntities                       int
	Enabled                           bool
	UpdateIntervalMS                  int
}

// OperationScope distinguishes receipt namespaces that can reuse the same ID.
type OperationScope uint8

const (
	ApplyOperation OperationScope = iota + 1
	ScheduleOperation
	PlanOperation
)

func (s OperationScope) String() string {
	switch s {
	case ApplyOperation:
		return "apply"
	case ScheduleOperation:
		return "schedule"
	case PlanOperation:
		return "plan"
	default:
		return ""
	}
}

type Event struct {
	Type                string
	Sequence            uint64
	At                  time.Time
	Entity              foundation.EntityID
	Stage               string
	MigrationID         string
	PreviousMigrationID string
	AuthorityOnly       bool
	PeerStatus          int
	CorrelationID       string
	TopologyVersion     uint64
	Geometry            *GeometryPublication
	PlayerObserver      bool
	GatewayObserver     bool
	ObserverID          uint64
	ObserverOperationID string
	ObserverSequence    uint64
	ObservationRevision uint64
	ObserverEntity      foundation.EntityID
	ObservationWorker   foundation.NodeID
	ObserverRef         string
	ReplicaRef          string
	ObserverReset       bool
	ObserverEntered     int
	ObserverLeft        int
	ViewVersion         foundation.Version
	HasLogicalTime      bool
	Tick                foundation.TickID
	SimTime             foundation.SimTime
	OperationID         string
	OperationName       string
	OperationScope      OperationScope
	TimerID             string
	TimerGroup          string
	Deadline            time.Time
	LogicalDeadline     foundation.SimTime
	Outcome             string
	Reason              string
	Actor               foundation.NodeID
	Owner               foundation.NodeID
	Cell                foundation.CellID
	AuthorityCell       foundation.CellID
	Source              foundation.NodeID
	Target              foundation.NodeID
	SourceCell          foundation.CellID
	TargetCell          foundation.CellID
	OldEpoch            foundation.Epoch
	Epoch               foundation.Epoch
	Version             foundation.Version
	PreviousVersion     foundation.Version
	Revision            int64
	PublicationRevision int64
	MotionBatches       uint64
	MotionRows          uint64
	TraceID             string
	SpanID              string

	ObserverConfiguration *ObserverConfigurationTransition
}

func (e Event) Correlation() string { return cmp.Or(e.CorrelationID, e.MigrationID) }

type Filter struct {
	DebugObserver        uint64
	PlayerObserver       foundation.EntityID
	HidePlayerProjection bool
	Type                 string
	Entity               foundation.EntityID
	Cell                 foundation.CellID
	MigrationID          string
	CorrelationID        string
	OperationID          string
	TimerID              string
	OperationName        string
	OperationScope       OperationScope

	TraceID string
}

func (f Filter) matches(e Event) bool {
	return (f.Type == "" || e.Type == f.Type) &&
		(f.Entity == 0 || e.Entity == f.Entity) &&
		(f.DebugObserver == 0 || e.ObservationRevision != 0 && e.ObserverID == f.DebugObserver) &&
		(f.PlayerObserver == 0 || (e.PlayerObserver || e.GatewayObserver) && e.ObserverEntity == f.PlayerObserver) &&
		(!f.HidePlayerProjection || !e.PlayerObserver || e.ObserverRef == "") &&
		(f.Cell == "" || e.Cell == f.Cell || e.AuthorityCell == f.Cell || e.SourceCell == f.Cell || e.TargetCell == f.Cell) &&
		(f.MigrationID == "" || e.MigrationID == f.MigrationID) &&
		(f.OperationID == "" || e.OperationID == f.OperationID) &&
		(f.TimerID == "" || e.TimerID == f.TimerID) &&
		(f.OperationName == "" || e.OperationName == f.OperationName && e.OperationScope == f.OperationScope) &&
		(f.CorrelationID == "" || e.Correlation() == f.CorrelationID) &&
		(f.TraceID == "" || e.TraceID == f.TraceID)
}

type Cursor struct {
	Sequence uint64
	Dropped  uint64
}

type Page struct {
	Events      []Event
	Next        Cursor
	More        bool
	Expired     bool
	Dropped     bool
	Ahead       bool
	Overwritten uint64
}

type journalSlot struct {
	mu       sync.Mutex
	event    Event
	finished atomic.Uint64
}

type Journal struct {
	slots   [Capacity]journalSlot
	tail    atomic.Uint64
	dropped atomic.Uint64
}

// Publish reserves a source sequence without waiting for unrelated writers.
// A slow reader of a reused slot can still force an explicit capture gap.
func (j *Journal) Publish(event Event) {
	j.publishReserved(j.tail.Add(1), event)
}

func (j *Journal) publishReserved(sequence uint64, event Event) {
	slot := &j.slots[(sequence-1)%Capacity]
	stored := false
	if slot.mu.TryLock() {
		if slot.event.Sequence < sequence && slot.finished.Load() < sequence {
			event.Sequence = sequence
			slot.event = event
			stored = true
		}
		slot.mu.Unlock()
	}
	if !stored {
		j.NoteLoss()
	}
	for last := slot.finished.Load(); last < sequence; last = slot.finished.Load() {
		if slot.finished.CompareAndSwap(last, sequence) {
			break
		}
	}
}

// NoteLoss marks a transition whose outcome was not confirmed or an event
// which could not be buffered. No event is fabricated to fill the gap.
func (j *Journal) NoteLoss() { j.NoteLossCount(1) }

// NoteLossCount accounts for skipped observations from one bounded publication.
func (j *Journal) NoteLossCount(count uint64) { j.dropped.Add(count) }

func (j *Journal) Read(after Cursor, limit int, filter Filter) Page {
	limit = min(max(limit, 1), MaxPage)
	var out Page
	head := j.tail.Load()
	out.Next = after
	out.Next.Dropped = j.dropped.Load()
	out.Dropped = after.Dropped < out.Next.Dropped
	out.Ahead = after.Sequence > head || after.Dropped > out.Next.Dropped
	if out.Ahead {
		out.Next.Sequence = 0
	}
	if head > Capacity {
		out.Overwritten = head - Capacity
		out.Expired = out.Next.Sequence < out.Overwritten
		out.Next.Sequence = max(out.Next.Sequence, out.Overwritten)
	}
	for out.Next.Sequence < head && len(out.Events) < limit {
		sequence := out.Next.Sequence + 1
		slot := &j.slots[(sequence-1)%Capacity]
		finished := slot.finished.Load()
		if finished < sequence {
			// The reservation is still in flight. A later read can
			// resume here even if a subsequent writer finished first.
			return out
		}
		slot.mu.Lock()
		event := slot.event
		slot.mu.Unlock()
		out.Next.Sequence = sequence
		if finished > sequence || event.Sequence > sequence {
			out.Expired = true
			if current := j.tail.Load(); current > Capacity {
				out.Overwritten = max(out.Overwritten, current-Capacity)
			}
			continue
		}
		if event.Sequence != sequence {
			// The producer could not store this sequence. It marks
			// loss before exposing the completed reservation.
			out.Next.Dropped = j.dropped.Load()
			out.Dropped = after.Dropped < out.Next.Dropped
			continue
		}
		if filter.matches(event) {
			out.Events = append(out.Events, event)
		}
	}
	out.More = out.Next.Sequence < head
	return out
}
