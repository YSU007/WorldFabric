package main

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

const fixtureTimerComponent = "fixture-recovered-timer"

type placementEvidence struct {
	OwnerNode        foundation.NodeID             `json:"owner_node"`
	OwnerCell        foundation.CellID             `json:"owner_cell"`
	SpatialCell      foundation.CellID             `json:"spatial_cell"`
	Epoch            foundation.Epoch              `json:"epoch"`
	RecordRevision   int64                         `json:"record_revision"`
	TopologyRevision int64                         `json:"topology_revision"`
	RouteVersion     uint64                        `json:"route_version"`
	GeometryVersion  uint64                        `json:"geometry_version"`
	StickyOwnership  bool                          `json:"sticky_ownership"`
	Bounds           foundation.Bounds             `json:"bounds"`
	Assignments      []mesh.Assignment             `json:"assignments"`
	MotionBarriers   []foundation.Bounds           `json:"motion_barriers"`
	PendingTimers    []authority.Timer             `json:"pending_timers"`
	Operations       authority.OperationInspection `json:"operations"`
}

type settlementEvidence struct {
	Status            string                        `json:"status"`
	Settled           placementEvidence             `json:"settled"`
	ObservedUnixNanos int64                         `json:"observed_unix_ns"`
	Component         entity.Component              `json:"component"`
	ScheduleReplay    authority.OperationInspection `json:"schedule_replay"`
	ReplayUnchanged   bool                          `json:"replay_unchanged"`
}

func (v *verifier) inspectPlacement(ctx context.Context, timerID string) (authority.Record, placementEvidence, error) {
	r, placement, err := v.store.GetActivePlacement(ctx, v.entity)
	if err != nil {
		return authority.Record{}, placementEvidence{}, err
	}
	top, err := v.store.TopologyState(ctx)
	if err != nil {
		return authority.Record{}, placementEvidence{}, err
	}
	audit, err := v.store.InspectOperations(ctx, v.entity, []string{"schedule:" + timerID, "fire:" + timerID})
	if err != nil {
		return authority.Record{}, placementEvidence{}, err
	}
	if placement.TopologyRevision != top.Revision || audit.RecordRevision != r.Revision ||
		r.Deleted || audit.Deleted || placement.Cell == "" || top.Topology.StickyOwnership != v.config.DurableStickyOwnership {
		return authority.Record{}, placementEvidence{}, errors.New("placement, authority and receipt reads disagree")
	}
	remote := placement.Cell != r.Authority.Cell
	if remote != v.config.DurableStickyOwnership {
		return authority.Record{}, placementEvidence{}, errors.New("held player does not exercise the configured placement policy")
	}
	return r, placementEvidence{
		OwnerNode: r.Authority.Node, OwnerCell: r.Authority.Cell, SpatialCell: placement.Cell,
		Epoch: r.Authority.Epoch, RecordRevision: r.Revision, TopologyRevision: top.Revision,
		RouteVersion: top.Topology.Version, GeometryVersion: placement.GeometryVersion,
		StickyOwnership: top.Topology.StickyOwnership, Bounds: top.Topology.Bounds,
		Assignments: top.Topology.Assignments, MotionBarriers: top.Topology.MotionBarriers,
		PendingTimers: r.Timers, Operations: audit,
	}, nil
}

func pendingPlacementTimer(record authority.Record, evidence placementEvidence, timerID string) (authority.Timer, error) {
	if len(record.Timers) != 1 || len(evidence.Operations.Receipts) != 2 {
		return authority.Timer{}, errors.New("expected one scheduled, unfired fixture timer")
	}
	timer := record.Timers[0]
	cmd := timer.Command
	receipt, fired := evidence.Operations.Receipts[0], evidence.Operations.Receipts[1]
	if timer.ID != timerID || timer.Group != "" || !timer.At.After(time.Now()) ||
		cmd.Kind != entity.SetComponent || cmd.Target != record.Authority.Entity || cmd.Key != fixtureTimerComponent ||
		!cmd.Component.Public || string(cmd.Component.Data) != timerID ||
		receipt.ID != "schedule:"+timerID || !receipt.Found || receipt.Outcome != authority.Applied ||
		fired.ID != "fire:"+timerID || fired.Found {
		return authority.Timer{}, errors.New("fixture timer or its original receipt did not remain pending")
	}
	return timer, nil
}

func (v *verifier) awaitSettlement(ctx context.Context, timer authority.Timer, active authority.Record) (settlementEvidence, error) {
	expected, err := entity.Restore(active.State)
	if err != nil {
		return settlementEvidence{}, err
	}
	if err := expected.Apply(timer.Command); err != nil {
		return settlementEvidence{}, err
	}
	next := time.NewTimer(max(0, time.Until(timer.At)))
	defer next.Stop()
	for {
		select {
		case <-ctx.Done():
			return settlementEvidence{}, fmt.Errorf("fixture timer did not settle during the allowed live workload: %w", ctx.Err())
		case <-next.C:
		}
		row, evidence, err := v.inspectPlacement(ctx, timer.ID)
		if err != nil || !evidence.Operations.Receipts[1].Found {
			next.Reset(100 * time.Millisecond)
			continue
		}
		receipt := evidence.Operations.Receipts[1]
		if row.Authority != active.Authority || row.Fencing != active.Fencing || row.Revision <= active.Revision ||
			len(row.Timers) != 0 || !reflect.DeepEqual(row.State, expected.Snapshot()) ||
			receipt.Outcome != authority.Applied || receipt.Owner != active.Authority.Node || receipt.Epoch != active.Authority.Epoch ||
			receipt.Revision != row.Revision || receipt.Version != row.State.Version || receipt.ViewVersion != row.State.ViewVersion {
			return settlementEvidence{}, errors.New("timer result is inconsistent with the standby authority and operation receipt")
		}
		observed := time.Now().UnixNano()
		replay := mesh.TimerRequest{ID: timer.ID, At: timer.At, Command: timer.Command}
		if err := mesh.Call(ctx, v.client, active.Authority.Endpoint, "/v2/timer", v.config.ClientToken, replay, nil); err != nil {
			return settlementEvidence{}, fmt.Errorf("original timer schedule replay did not acknowledge: %w", err)
		}
		readback, stable, err := v.inspectPlacement(ctx, timer.ID)
		if err != nil || !reflect.DeepEqual(readback, row) || !reflect.DeepEqual(stable, evidence) {
			return settlementEvidence{}, errors.New("replaying the original schedule changed canonical state or receipts")
		}
		return settlementEvidence{
			Status: "settled", Settled: evidence, ObservedUnixNanos: observed, Component: row.State.Components[fixtureTimerComponent],
			ScheduleReplay: stable.Operations, ReplayUnchanged: true,
		}, nil
	}
}
