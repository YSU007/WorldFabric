package worker

import (
	"context"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

func (b *Backend) Topology(ctx context.Context, world foundation.WorldID, space foundation.SpaceID) (v1.TopologyReport, error) {
	if world != b.id.World || space != b.id.Space {
		return v1.TopologyReport{}, v1.ErrNotFound
	}
	inspection, err := b.node.InspectTopologyStatus(ctx)
	top := inspection.Topology
	if ctx.Err() != nil {
		return v1.TopologyReport{}, ctx.Err()
	}
	report := v1.TopologyReport{WorldID: world, SpaceID: space, AssignmentSource: "unavailable",
		Partial: true, Cells: []v1.Cell{}}
	role, routingMode := "worker", v1.RoutingEntityAuthority
	if inspection.Standby {
		role, routingMode = "standby", ""
	}
	if err == nil {
		timestamp := time.Now().UTC()
		report.Partial = false
		report.AssignmentSource = "configured"
		if b.id.Durable {
			report.AssignmentSource = "durable"
		}
		report.AssignmentSampledAt = &timestamp
		report.TopologyVersion = top.Version
		report.Cells = make([]v1.Cell, 0, len(top.Assignments))
		for _, row := range top.Assignments {
			report.Cells = append(report.Cells, v1.Cell{ID: row.Cell, Worker: row.Node, Bounds: row.Bounds})
		}
	}
	now := time.Now().UTC()
	report.CollectedAt = now
	for _, sample := range inspection.RecentPeers {
		report.ObservedRPC = append(report.ObservedRPC, v1.WorkerRPCObservation{From: b.id.Worker, To: sample.Peer,
			SourceInstanceID: b.id.Incarnation, TargetInstanceID: sample.Instance, Operation: sample.Operation, AcknowledgedAt: sample.At.UTC()})
	}
	var authority *v1.AuthorityCount
	if count := inspection.Authority; count != nil {
		authority = &v1.AuthorityCount{Entities: uint64(count.Entities), SampledAt: count.SampledAt, TopologyVersion: top.Version}
	}
	var recovery *v1.TopologyRecovery
	if at := inspection.RecoveredAuthorityAt; at != nil && role == "worker" {
		recovery = &v1.TopologyRecovery{Kind: v1.RecoveryAuthorityReattached, At: *at}
	}
	report.Nodes = []v1.TopologyNode{{
		ID: b.id.Worker, InstanceID: b.id.Incarnation, EngineVersion: engineVersion(), Authority: authority,
		Role: role, RoutingMode: routingMode, Connection: "connected", Ready: &inspection.Ready, SampledAt: &now, Recovery: recovery,
	}}
	return report, nil
}
