package worker

import (
	"context"
	"strings"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

func (b *Backend) Storage(ctx context.Context, world foundation.WorldID, space foundation.SpaceID) (v1.StorageReport, error) {
	if world != b.id.World || space != b.id.Space {
		return v1.StorageReport{}, v1.ErrNotFound
	}
	if !b.node.HasStorageInspection() {
		return v1.StorageReport{}, v1.ErrUnsupported
	}
	sample, err := b.node.InspectStorage(ctx)
	if err != nil {
		return v1.StorageReport{}, inspectError(err)
	}
	out := v1.StorageReport{WorldID: world, SpaceID: space, WorkerID: b.id.Worker, InstanceID: b.id.Incarnation,
		Configured: sample.Configured, SampledAt: sample.SampledAt.UTC(), Partial: sample.Partial, Divergent: sample.Divergent,
		Endpoints: make([]v1.StorageEndpoint, 0, len(sample.Endpoints))}
	for _, row := range sample.Endpoints {
		endpoint := v1.StorageEndpoint{Slot: row.Slot, Connection: "unavailable"}
		if row.Responded {
			endpoint.Connection = "responding"
			endpoint.ClusterID, endpoint.MemberID, endpoint.LeaderID, endpoint.RaftTerm = row.ClusterID, row.MemberID, row.LeaderID, row.RaftTerm
			if len(row.Version) <= 64 && !strings.ContainsFunc(row.Version, func(r rune) bool {
				return r != '.' && r != '+' && r != '-' && !(r >= '0' && r <= '9') &&
					!(r >= 'a' && r <= 'z') && !(r >= 'A' && r <= 'Z')
			}) {
				endpoint.Version = row.Version
			}
			endpoint.Learner, endpoint.Problems, endpoint.ProbeTimeNS = &row.Learner, &row.Problems, int64(row.Latency)
			endpoint.DBSizeBytes, endpoint.DBInUseBytes = row.DBSize, row.DBInUse
		}
		out.Endpoints = append(out.Endpoints, endpoint)
	}
	if membership := sample.Membership; membership != nil {
		out.Membership = &v1.StorageMembership{ClusterID: membership.ClusterID, SourceSlot: membership.SourceSlot,
			SampledAt: membership.SampledAt.UTC(), Members: make([]v1.StorageMember, 0, len(membership.Members))}
		for _, member := range membership.Members {
			out.Membership.Members = append(out.Membership.Members, v1.StorageMember{
				ID: member.ID, Started: member.Started, Learner: member.Learner,
			})
		}
	}
	return out, nil
}
