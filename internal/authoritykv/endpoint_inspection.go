package authoritykv

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"sync"
	"time"
)

const (
	maxInspectedEndpoints = 8
	maxInspectedMembers   = 16
	storageMemberListPath = "/v3/cluster/member/list"
	endpointSampleTTL     = 3 * time.Second
)

type EndpointStatus struct {
	Slot      int
	ClusterID uint64
	MemberID  uint64
	LeaderID  uint64
	RaftTerm  uint64
	Version   string
	Learner   bool
	Responded bool
	Problems  int
	Latency   time.Duration
	DBSize    uint64
	DBInUse   uint64
}

type EndpointInspection struct {
	SampledAt  time.Time
	Configured int
	Partial    bool
	Divergent  bool
	Endpoints  []EndpointStatus
	Membership *StorageMembership
}

type StorageMember struct {
	ID      uint64
	Started bool
	Learner bool
}

type StorageMembership struct {
	ClusterID  uint64
	SourceSlot int
	SampledAt  time.Time
	Members    []StorageMember
}

type endpointInspectionCache struct {
	mu     sync.Mutex
	latest EndpointInspection
}

// InspectEndpoints reports the actual replies of configured authority clients.
// It uses the same storage credentials, never follows a response address, and
// does not update the write-leader preference or perform a KV operation.
func (e *Etcd) InspectEndpoints(ctx context.Context) (EndpointInspection, error) {
	cache := &e.endpointInspection
	if !cache.mu.TryLock() {
		return EndpointInspection{}, ErrUnavailable
	}
	defer cache.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return EndpointInspection{}, err
	}
	if !cache.latest.SampledAt.IsZero() && time.Since(cache.latest.SampledAt) < endpointSampleTTL {
		return cache.latest, nil
	}
	size := min(len(e.endpoints), maxInspectedEndpoints)
	output := EndpointInspection{Configured: len(e.endpoints), Partial: size != len(e.endpoints),
		Endpoints: make([]EndpointStatus, size)}
	probe, cancel := context.WithTimeout(ctx, readLeaderTimeout)
	defer cancel()
	var wait sync.WaitGroup
	for i, endpoint := range e.endpoints[:size] {
		wait.Add(1)
		go func() {
			defer wait.Done()
			start := time.Now()
			result := EndpointStatus{Slot: i + 1}
			raw, err := e.postReading(probe, endpoint, readLeaderStatusPath, []byte("{}"), readLeaderStatusBody)
			var status struct {
				readLeaderStatus
				DBSize  json.RawMessage `json:"dbSize"`
				DBInUse json.RawMessage `json:"dbSizeInUse"`
			}
			if err == nil && json.Unmarshal(raw, &status) == nil && status.Header.Cluster != 0 && status.Header.Member != 0 {
				result.ClusterID = uint64(status.Header.Cluster)
				result.MemberID = uint64(status.Header.Member)
				result.RaftTerm = uint64(status.Header.Term)
				result.LeaderID = uint64(status.Leader)
				result.Version = status.Version
				result.Learner = status.Learner || status.LearnerSnake
				result.Responded = true
				result.Problems = len(status.Errors)
				result.Latency = time.Since(start)
				var size, inUse readLeaderID
				if size.UnmarshalJSON(status.DBSize) == nil && inUse.UnmarshalJSON(status.DBInUse) == nil &&
					inUse > 0 && inUse <= size {
					result.DBSize, result.DBInUse = uint64(size), uint64(inUse)
				}
			}
			output.Endpoints[i] = result
		}()
	}
	wait.Wait()
	if err := ctx.Err(); err != nil {
		return EndpointInspection{}, err
	}
	var cluster uint64
	for _, endpoint := range output.Endpoints {
		if !endpoint.Responded {
			output.Partial = true
			continue
		}
		if cluster == 0 {
			cluster = endpoint.ClusterID
		} else if cluster != endpoint.ClusterID {
			output.Divergent = true
			output.Partial = true
		}
	}
	if cluster != 0 && !output.Divergent {
		output.Membership = e.inspectMembers(ctx, cluster, output.Endpoints)
	}
	if err := ctx.Err(); err != nil {
		return EndpointInspection{}, err
	}
	output.SampledAt = time.Now()
	cache.latest = output
	return output, nil
}

func (e *Etcd) inspectMembers(ctx context.Context, cluster uint64, statuses []EndpointStatus) *StorageMembership {
	probe, cancel := context.WithTimeout(ctx, readLeaderTimeout)
	defer cancel()
	for _, status := range statuses {
		if !status.Responded || probe.Err() != nil {
			continue
		}
		raw, err := e.postReading(probe, e.endpoints[status.Slot-1], storageMemberListPath,
			[]byte(`{"linearizable":true}`), readLeaderStatusBody)
		var list struct {
			Header struct {
				Cluster readLeaderID `json:"cluster_id"`
				Member  readLeaderID `json:"member_id"`
			} `json:"header"`
			Members []struct {
				ID           readLeaderID `json:"ID"`
				Name         string       `json:"name"`
				Learner      bool         `json:"isLearner"`
				LearnerSnake bool         `json:"is_learner"`
			} `json:"members"`
		}
		if err != nil || json.Unmarshal(raw, &list) != nil || uint64(list.Header.Cluster) != cluster ||
			uint64(list.Header.Member) != status.MemberID || len(list.Members) == 0 || len(list.Members) > maxInspectedMembers {
			continue
		}
		members := make([]StorageMember, 0, len(list.Members))
		seen := make(map[uint64]bool, len(list.Members))
		for _, row := range list.Members {
			id := uint64(row.ID)
			if id == 0 || seen[id] {
				break
			}
			seen[id] = true
			members = append(members, StorageMember{ID: id, Started: row.Name != "", Learner: row.Learner || row.LearnerSnake})
		}
		if len(members) != len(list.Members) || !seen[status.MemberID] {
			continue
		}
		slices.SortFunc(members, func(a, b StorageMember) int {
			return cmp.Compare(a.ID, b.ID)
		})
		return &StorageMembership{ClusterID: cluster, SourceSlot: status.Slot, SampledAt: time.Now(), Members: members}
	}
	return nil
}
