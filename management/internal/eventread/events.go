// Package eventread maps runtime diagnostic pages into the v1 contract.
package eventread

import (
	"context"
	"fmt"
	"slices"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/runtimeevents"
	v1 "distributed_world_engine/management/v1"
)

type handoffPayload struct {
	Stage               string            `json:"stage"`
	Revision            int64             `json:"revision,string"`
	Authority           foundation.NodeID `json:"authority"`
	Source              foundation.NodeID `json:"source"`
	Target              foundation.NodeID `json:"target"`
	SourceCell          foundation.CellID `json:"sourceCell"`
	TargetCell          foundation.CellID `json:"targetCell"`
	PreviousMigrationID string            `json:"previousMigrationId,omitempty"`
	AuthorityOnly       bool              `json:"authorityOnly,omitempty"`
}

type activationPayload struct {
	Stage               string             `json:"stage"`
	Method              string             `json:"method"`
	Revision            int64              `json:"revision,string"`
	PublicationRevision int64              `json:"publicationRevision,string"`
	ViewVersion         foundation.Version `json:"viewVersion,string"`
	AuthorityOnly       bool               `json:"authorityOnly,omitempty"`
}

type handoffFailurePayload struct {
	AuthorityOnly bool              `json:"authorityOnly,omitempty"`
	Reason        string            `json:"reason"`
	Stage         string            `json:"stage,omitempty"`
	Revision      int64             `json:"revision,string,omitempty"`
	PeerStatus    int               `json:"peerStatus,omitempty"`
	Source        foundation.NodeID `json:"source"`
	Target        foundation.NodeID `json:"target"`
	SourceCell    foundation.CellID `json:"sourceCell"`
	TargetCell    foundation.CellID `json:"targetCell"`
}

type entityLifecyclePayload struct {
	Revision             int64              `json:"revision,string,omitempty"`
	Authority            foundation.NodeID  `json:"authority,omitempty"`
	AuthorityCell        foundation.CellID  `json:"authorityCell,omitempty"`
	PreviousCell         foundation.CellID  `json:"previousCell,omitempty"`
	TargetCell           foundation.CellID  `json:"targetCell,omitempty"`
	PreviousEpoch        foundation.Epoch   `json:"previousEpoch,string,omitempty"`
	PreviousStateVersion foundation.Version `json:"previousStateVersion,string,omitempty"`
	ViewVersion          foundation.Version `json:"viewVersion,string,omitempty"`
	Reason               string             `json:"reason,omitempty"`
	TimerID              string             `json:"timerId,omitempty"`
}

type timerPayload struct {
	OperationScope string              `json:"operationScope,omitempty"`
	Revision       int64               `json:"revision,string,omitempty"`
	ID             string              `json:"timerId"`
	Group          string              `json:"group,omitempty"`
	Deadline       *time.Time          `json:"deadline,omitempty"`
	DeadlineNS     *foundation.SimTime `json:"deadlineNs,string,omitempty"`
	Outcome        string              `json:"outcome,omitempty"`
	Reason         string              `json:"reason,omitempty"`
}

type geometryPayload struct {
	PreviousVersion  uint64  `json:"previousTopologyVersion,string"`
	Revision         int64   `json:"revision,string,omitempty"`
	SpatialChanges   *uint64 `json:"spatialReassignments,string,omitempty"`
	AuthorityChanges *uint64 `json:"authorityReassignments,string,omitempty"`
	RecordWrites     *uint64 `json:"rewrittenRecords,string,omitempty"`
}

type commandPayload struct {
	OperationScope string            `json:"operationScope,omitempty"`
	Revision       int64             `json:"revision,string,omitempty"`
	Authority      foundation.NodeID `json:"authority,omitempty"`
	Outcome        string            `json:"outcome,omitempty"`
	Reason         string            `json:"reason,omitempty"`
}

type ghostPayload struct {
	AuthorityCell  foundation.CellID  `json:"authorityCell"`
	ViewVersion    foundation.Version `json:"viewVersion,string,omitempty"`
	SupplierWorker foundation.NodeID  `json:"supplierWorker,omitempty"`
	Scope          string             `json:"scope,omitempty"`
	ReplicaRef     string             `json:"replicaRef,omitempty"`
}

type observerPayload struct {
	ConfigurationRevision uint64              `json:"configurationRevision,string,omitempty"`
	ObserverEntity        foundation.EntityID `json:"observerEntity,string,omitempty"`
	ObserverID            uint64              `json:"observerId,string,omitempty"`
	ObserverRef           string              `json:"observerRef,omitempty"`
	ObservationSequence   uint64              `json:"observationSequence,string,omitempty"`
	ObservationWorker     foundation.NodeID   `json:"observationWorkerId,omitempty"`
	Scope                 string              `json:"scope,omitempty"`
	Reason                string              `json:"reason,omitempty"`
	ViewVersion           foundation.Version  `json:"viewVersion,string,omitempty"`
	Reset                 bool                `json:"reset,omitempty"`
	Entered               *int                `json:"entered,omitempty"`
	Left                  *int                `json:"left,omitempty"`

	PreviousConfiguration  *v1.DebugObserverConfiguration `json:"previousConfiguration,omitempty"`
	EffectiveConfiguration *v1.DebugObserverConfiguration `json:"effectiveConfiguration,omitempty"`
	PreviouslyOverridden   *bool                          `json:"previouslyOverridden,omitempty"`
	Overridden             *bool                          `json:"overridden,omitempty"`
}

type workerLifecyclePayload struct {
	Reason  string            `json:"reason,omitempty"`
	Subject foundation.NodeID `json:"subject,omitempty"`
	Standby foundation.NodeID `json:"standby,omitempty"`
}

type recoveryPayload struct {
	Revision      int64            `json:"revision,string"`
	PreviousEpoch foundation.Epoch `json:"previousEpoch,string"`
	Reason        string           `json:"reason,omitempty"`
}

type Source struct {
	World      foundation.WorldID
	Space      foundation.SpaceID
	ID         string
	Generation string
	Instance   string
}

type ReadFunc func(runtimeevents.Cursor, int, runtimeevents.Filter, string) runtimeevents.Page

func Read(ctx context.Context, q v1.EventQuery, source Source, read ReadFunc, commandID func(string) string) (v1.EventPage, error) {
	if err := ctx.Err(); err != nil {
		return v1.EventPage{}, err
	}
	if q.World != source.World || q.Space != source.Space || q.Worker != "" && string(q.Worker) != source.ID {
		return v1.EventPage{}, v1.ErrNotFound
	}
	limit := q.Limit
	if limit == 0 {
		limit = v1.MaxEventPage
	}
	if limit < 1 || limit > v1.MaxEventPage {
		return v1.EventPage{}, v1.ErrBadQuery
	}
	after := runtimeevents.Cursor{Sequence: q.After.Sequence, Dropped: q.After.Dropped}
	reset := q.After.Generation != "" && q.After.Generation != source.Generation
	if reset {
		after = runtimeevents.Cursor{}
	}
	var operationScope runtimeevents.OperationScope
	switch q.Operation {
	case v1.ReceiptSchedule:
		operationScope = runtimeevents.ScheduleOperation
	case v1.ReceiptPlan:
		operationScope = runtimeevents.PlanOperation
	}
	page := read(after, limit, runtimeevents.Filter{
		DebugObserver: q.DebugObserverID, PlayerObserver: q.PlayerObserverEntity, HidePlayerProjection: q.PlayerObserverEntity == 0,
		Type: q.Type, Entity: q.Entity, Cell: q.Cell, MigrationID: q.MigrationID, CorrelationID: q.CorrelationID, TraceID: q.TraceID, TimerID: q.TimerID,
		OperationName: q.OperationID, OperationScope: operationScope,
	}, q.CommandID)
	out := v1.EventPage{
		SourceID: source.ID, Events: make([]v1.Event, 0, len(page.Events)),
		Next: v1.EventCursor{Generation: source.Generation, Sequence: page.Next.Sequence, Dropped: page.Next.Dropped},
		More: page.More, Overwritten: page.Overwritten, CollectedAt: time.Now().UTC(),
	}
	if reset {
		out.Gap = append(out.Gap, "generation_changed")
	}
	if page.Ahead {
		out.Gap = append(out.Gap, "cursor_ahead")
	}
	if page.Expired {
		out.Gap = append(out.Gap, "overwritten")
	}
	if page.Dropped {
		out.Gap = append(out.Gap, "capture_incomplete")
	}
	for _, e := range page.Events {
		class := v1.EventClassLifecycle
		switch e.Type {
		case runtimeevents.HandoffReadyFailed, runtimeevents.ActivationFailed, runtimeevents.AuthorityRejected, runtimeevents.CommandRejected,
			runtimeevents.TimerFailed, runtimeevents.WorkerMembershipLost, runtimeevents.TickMotionCommitted:
			class = v1.EventClassDiagnostic
		}
		event := v1.Event{
			SchemaVersion: v1.Version, EventOrigin: v1.NativeRuntimeEvent, EventClass: class,
			ID: fmt.Sprintf("%s:%d", source.Generation, e.Sequence), Type: e.Type,
			InstanceID: source.Instance, SourceGeneration: source.Generation, SourceID: out.SourceID,
			WorldID: source.World, SpaceID: source.Space, Sequence: e.Sequence, Timestamp: e.At,
			EntityID: e.Entity, WorkerID: e.Actor, CellID: e.Cell, Epoch: e.Epoch, StateVersion: e.Version, TopologyVersion: e.TopologyVersion,
			MigrationID: e.MigrationID, CorrelationID: e.Correlation(), TraceID: e.TraceID, SpanID: e.SpanID, TimerID: e.TimerID,
		}
		for _, cell := range [...]foundation.CellID{e.AuthorityCell, e.SourceCell, e.TargetCell} {
			if cell != "" && cell != e.Cell && !slices.Contains(event.RelatedCells, cell) {
				event.RelatedCells = append(event.RelatedCells, cell)
			}
		}
		if e.OperationName != "" {
			event.Operation = v1.ReceiptOperation(e.OperationScope.String())
			event.OperationID = e.OperationName
		}
		if commandID != nil {
			event.CommandID = commandID(e.OperationID)
		}
		if e.HasLogicalTime {
			tick, simTime := e.Tick, e.SimTime
			event.LogicalTick, event.SimTimeNS = &tick, &simTime
		}
		switch e.Type {
		case runtimeevents.HandoffStage:
			event.Payload = handoffPayload{Stage: e.Stage, Revision: e.Revision, Authority: e.Owner, Source: e.Source, Target: e.Target,
				SourceCell: e.SourceCell, TargetCell: e.TargetCell, PreviousMigrationID: e.PreviousMigrationID, AuthorityOnly: e.AuthorityOnly}
		case runtimeevents.ActivationConfirmed:
			event.Payload = activationPayload{Stage: e.Stage, Method: e.Reason, Revision: e.Revision,
				PublicationRevision: e.PublicationRevision, ViewVersion: e.ViewVersion, AuthorityOnly: e.AuthorityOnly}
		case runtimeevents.HandoffReadyFailed, runtimeevents.ActivationFailed:
			event.Payload = handoffFailurePayload{Reason: e.Reason, Stage: e.Stage, Revision: e.Revision,
				PeerStatus: e.PeerStatus, Source: e.Source, Target: e.Target, SourceCell: e.SourceCell, TargetCell: e.TargetCell, AuthorityOnly: e.AuthorityOnly}
		case runtimeevents.EntityCreated, runtimeevents.EntityDeleted, runtimeevents.EntityChanged, runtimeevents.SpatialChanged,
			runtimeevents.LocalAuthorityChanged, runtimeevents.AuthorityRejected:
			event.Payload = entityLifecyclePayload{Revision: e.Revision, Authority: e.Owner, AuthorityCell: e.AuthorityCell,
				PreviousCell: e.SourceCell, TargetCell: e.TargetCell, PreviousEpoch: e.OldEpoch,
				PreviousStateVersion: e.PreviousVersion, ViewVersion: e.ViewVersion, Reason: e.Reason, TimerID: e.TimerID}
		case runtimeevents.TickMotionCommitted:
			event.Payload = struct {
				Batches uint64 `json:"acknowledgedBatches,string"`
				Rows    uint64 `json:"committedRows,string"`
			}{Batches: e.MotionBatches, Rows: e.MotionRows}
		case runtimeevents.WorldCreated, runtimeevents.SpaceStarted, runtimeevents.SpaceStopped:
			event.Payload = struct {
				Reason   string `json:"reason,omitempty"`
				Revision int64  `json:"revision,string,omitempty"`
			}{Reason: e.Reason, Revision: e.Revision}
		case runtimeevents.GeometryPublished:
			if geometry := e.Geometry; geometry != nil {
				payload := geometryPayload{PreviousVersion: geometry.PreviousVersion, Revision: e.Revision}
				if geometry.Local {
					payload.SpatialChanges, payload.AuthorityChanges = &geometry.SpatialChanges, &geometry.AuthorityChanges
				} else {
					payload.RecordWrites = &geometry.RecordWrites
					if geometry.Sticky {
						payload.AuthorityChanges = &geometry.AuthorityChanges
					}
				}
				event.Payload = payload
			}
		case runtimeevents.TimerScheduled, runtimeevents.TimerCancelled, runtimeevents.TimerFired, runtimeevents.TimerFailed:
			payload := timerPayload{Revision: e.Revision, ID: e.TimerID, Group: e.TimerGroup, Outcome: e.Outcome, Reason: e.Reason, OperationScope: e.OperationScope.String()}
			if e.HasLogicalTime {
				deadline := e.LogicalDeadline
				payload.DeadlineNS = &deadline
			} else if !e.Deadline.IsZero() {
				payload.Deadline = &e.Deadline
			}
			event.Payload = payload
		case runtimeevents.CommandAccepted, runtimeevents.CommandCommitted, runtimeevents.CommandReplayed, runtimeevents.CommandRejected:
			event.Payload = commandPayload{Revision: e.Revision, Authority: e.Owner, Outcome: e.Outcome, Reason: e.Reason, OperationScope: e.OperationScope.String()}
		case runtimeevents.WorkerStarted, runtimeevents.WorkerStopped, runtimeevents.WorkerMembershipLost, runtimeevents.StandbyTakeover:
			event.Payload = workerLifecyclePayload{Reason: e.Reason, Subject: e.Source, Standby: e.Target}
		case runtimeevents.GhostCreated, runtimeevents.GhostUpdated, runtimeevents.GhostRemoved:
			event.Payload = ghostPayload{AuthorityCell: e.AuthorityCell, ViewVersion: e.ViewVersion, SupplierWorker: e.Source, Scope: e.Reason, ReplicaRef: e.ReplicaRef}
		case runtimeevents.ObserverCreated, runtimeevents.ObserverClosed, runtimeevents.ObserverResynced,
			runtimeevents.ObserverMembershipChanged, runtimeevents.ObserverConfigurationChanged, runtimeevents.ObserverConfigurationRejected,
			runtimeevents.ObserverEnabled, runtimeevents.ObserverDisabled, runtimeevents.AOIEntered, runtimeevents.AOILeft:
			payload := observerPayload{ObserverID: e.ObserverID, ObserverRef: e.ObserverRef, ConfigurationRevision: e.ObservationRevision,
				ObserverEntity: e.ObserverEntity, ObservationSequence: e.ObserverSequence,
				ViewVersion: e.ViewVersion, Reset: e.ObserverReset, Reason: e.Reason}
			switch {
			case e.PlayerObserver || e.GatewayObserver:
				payload.Scope = "player_projection"
			case e.ObservationRevision != 0:
				payload.Scope = "debug"
			case e.ObserverEntity != 0:
				payload.Scope = "player_projection"
			case e.ObserverRef != "":
				payload.Scope = "regional_hold"
			}
			if e.Type == runtimeevents.ObserverMembershipChanged {
				payload.Entered, payload.Left = &e.ObserverEntered, &e.ObserverLeft
			}
			debugDetail := q.DebugObserverID != 0 && e.ObserverID == q.DebugObserverID
			playerDetail := q.PlayerObserverEntity != 0 && e.PlayerObserver && e.ObserverEntity == q.PlayerObserverEntity
			if debugDetail || playerDetail {
				event.OperationID = e.ObserverOperationID
			}
			if e.GatewayObserver && q.PlayerObserverEntity != 0 && e.ObserverEntity == q.PlayerObserverEntity {
				payload.ObservationWorker = e.ObservationWorker
			}
			if change := e.ObserverConfiguration; change != nil && (debugDetail || playerDetail) {
				payload.PreviousConfiguration = observerConfiguration(change.Previous)
				payload.EffectiveConfiguration = observerConfiguration(change.Effective)
				previous, current := change.PreviouslyOverridden, change.Overridden
				payload.PreviouslyOverridden, payload.Overridden = &previous, &current
			}
			event.Payload = payload
		case runtimeevents.Recovered, runtimeevents.WorkerRecovered:
			event.Payload = recoveryPayload{Revision: e.Revision, PreviousEpoch: e.OldEpoch, Reason: e.Reason}
		}
		out.Events = append(out.Events, event)
	}
	return out, nil
}

func observerConfiguration(value runtimeevents.ObserverConfiguration) *v1.DebugObserverConfiguration {
	return &v1.DebugObserverConfiguration{Shape: value.Shape, Radius: value.Radius, Width: value.Width,
		Height: value.Height, Hysteresis: value.Hysteresis, Offset: value.Offset, MaxEntities: value.MaxEntities, Enabled: value.Enabled,
		UpdateIntervalMS: value.UpdateIntervalMS}
}
