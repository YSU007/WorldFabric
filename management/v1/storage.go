package v1

import (
	"context"
	"net/http"
	"time"

	"distributed_world_engine/engine/foundation"
)

const (
	MaxStorageEndpoints = 8
	MaxStorageMembers   = 16
)

type StorageMember struct {
	ID      uint64 `json:"id,string"`
	Started bool   `json:"started"`
	Learner bool   `json:"learner"`
}

type StorageMembership struct {
	ClusterID  uint64          `json:"clusterId,string"`
	SourceSlot int             `json:"sourceSlot"`
	SampledAt  time.Time       `json:"sampledAt"`
	Members    []StorageMember `json:"members"`
}

type StorageEndpoint struct {
	Slot         int    `json:"slot"`
	Connection   string `json:"connection"`
	ClusterID    uint64 `json:"clusterId,string,omitempty"`
	MemberID     uint64 `json:"memberId,string,omitempty"`
	LeaderID     uint64 `json:"leaderId,string,omitempty"`
	RaftTerm     uint64 `json:"raftTerm,string,omitempty"`
	Version      string `json:"version,omitempty"`
	Learner      *bool  `json:"learner,omitempty"`
	Problems     *int   `json:"problems,omitempty"`
	ProbeTimeNS  int64  `json:"probeTimeNs,string,omitempty"`
	DBSizeBytes  uint64 `json:"dbSizeBytes,string,omitempty"`
	DBInUseBytes uint64 `json:"dbInUseBytes,string,omitempty"`
}

type StorageReport struct {
	WorldID    foundation.WorldID `json:"worldId"`
	SpaceID    foundation.SpaceID `json:"spaceId"`
	WorkerID   foundation.NodeID  `json:"workerId"`
	InstanceID string             `json:"instanceId"`
	Configured int                `json:"configured"`
	SampledAt  time.Time          `json:"sampledAt"`
	Partial    bool               `json:"partial"`
	Divergent  bool               `json:"divergent"`
	Endpoints  []StorageEndpoint  `json:"endpoints"`
	Membership *StorageMembership `json:"membership,omitempty"`
}

type StorageReader interface {
	Storage(context.Context, foundation.WorldID, foundation.SpaceID) (StorageReport, error)
}

func StorageHandler(resolve func(*http.Request) (Backend, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		world, space, err := ParseScope(r.URL.Query())
		if err != nil {
			WriteError(w, err)
			return
		}
		backend, err := resolve(r)
		if err != nil {
			WriteError(w, err)
			return
		}
		reader, ok := backend.(StorageReader)
		if !ok {
			WriteError(w, ErrUnsupported)
			return
		}
		out, err := reader.Storage(r.Context(), world, space)
		reply(w, out, err)
	}
}

func (c *Client) Storage(ctx context.Context, world foundation.WorldID, space foundation.SpaceID) (StorageReport, error) {
	var report StorageReport
	if err := c.get(ctx, "/storage", scope(world, space), &report); err != nil {
		return StorageReport{}, err
	}
	if report.WorldID != world || report.SpaceID != space || report.WorkerID == "" ||
		report.InstanceID == "" || report.SampledAt.IsZero() || report.Configured < 1 ||
		len(report.Endpoints) != min(report.Configured, MaxStorageEndpoints) {
		return StorageReport{}, ErrUnavailable
	}
	for i, endpoint := range report.Endpoints {
		if endpoint.Slot != i+1 || (endpoint.DBSizeBytes > 0 && endpoint.DBInUseBytes == 0) ||
			endpoint.DBInUseBytes > endpoint.DBSizeBytes {
			return StorageReport{}, ErrUnavailable
		}
		switch endpoint.Connection {
		case "responding":
			if endpoint.ClusterID == 0 || endpoint.MemberID == 0 || endpoint.Problems == nil ||
				*endpoint.Problems < 0 || endpoint.Learner == nil || endpoint.ProbeTimeNS <= 0 || len(endpoint.Version) > 64 {
				return StorageReport{}, ErrUnavailable
			}
		case "unavailable":
			if endpoint.ClusterID != 0 || endpoint.MemberID != 0 || endpoint.Learner != nil || endpoint.DBSizeBytes != 0 || !report.Partial {
				return StorageReport{}, ErrUnavailable
			}
		default:
			return StorageReport{}, ErrUnavailable
		}
	}
	if membership := report.Membership; membership != nil {
		if report.Divergent || membership.ClusterID == 0 || membership.SourceSlot < 1 || membership.SourceSlot > len(report.Endpoints) ||
			membership.SampledAt.IsZero() || membership.SampledAt.After(report.SampledAt) ||
			len(membership.Members) == 0 || len(membership.Members) > MaxStorageMembers {
			return StorageReport{}, ErrUnavailable
		}
		source := report.Endpoints[membership.SourceSlot-1]
		if source.Connection != "responding" || source.ClusterID != membership.ClusterID {
			return StorageReport{}, ErrUnavailable
		}
		var previous uint64
		foundSource := false
		for _, member := range membership.Members {
			if member.ID <= previous {
				return StorageReport{}, ErrUnavailable
			}
			foundSource = foundSource || member.ID == source.MemberID
			previous = member.ID
		}
		if !foundSource {
			return StorageReport{}, ErrUnavailable
		}
	}
	return report, nil
}
