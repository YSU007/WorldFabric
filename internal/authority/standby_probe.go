package authority

import (
	"context"
	"encoding/json"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// LeasedMemberObservation identifies one exact leased member registration.
// Values are comparable so a probe can reset when the registration changes.
type LeasedMemberObservation struct {
	Member        mesh.Member
	store         *Store
	boundMember   mesh.Member
	cluster       uint64
	revision      int64
	leaseID       int64
	value         string
	leaseRevision int64
}

type standbyProbeFence struct {
	Incarnation string `json:"incarnation"`
	Cluster     uint64 `json:"cluster"`
	Revision    int64  `json:"revision"`
	LeaseID     int64  `json:"lease_id"`
}

func (o LeasedMemberObservation) fence() standbyProbeFence {
	return standbyProbeFence{Incarnation: o.boundMember.Incarnation, Cluster: o.cluster, Revision: o.revision, LeaseID: o.leaseID}
}

// ObserveLeasedMember reads the source member and its permanent leased-member
// marker in one linearizable snapshot. ErrNoMember means absence.
func (s *Store) ObserveLeasedMember(ctx context.Context, node foundation.NodeID) (LeasedMemberObservation, error) {
	if !validName(string(node)) {
		return LeasedMemberObservation{}, authoritykv.ErrInvalid
	}
	key, history := s.memberKey(node), s.leasedMemberKey(node)
	read, cluster, err := s.readStandbyProbeKeys(ctx, key, history)
	if err != nil {
		return LeasedMemberObservation{}, err
	}
	member, value, err := s.readMemberValue(ctx, read.get, node)
	if err != nil {
		// An invalid registration must be distinguished from actual absence.
		return LeasedMemberObservation{}, ErrFenced
	}
	if value.Revision == 0 {
		return LeasedMemberObservation{}, ErrNoMember
	}
	stamp := read.values[history]
	if value.LeaseID == 0 || stamp.Key == "" || stamp.LeaseID != 0 ||
		stamp.Revision != value.Revision || string(stamp.Data) != member.Incarnation {
		return LeasedMemberObservation{}, ErrFenced
	}
	return LeasedMemberObservation{Member: member, store: s, boundMember: member,
		cluster: cluster, revision: value.Revision, leaseID: value.LeaseID,
		value: string(value.Data), leaseRevision: stamp.Revision}, nil
}

// ApplyFailoverAfterProbe atomically fences the observed source and reserves
// the normal same-Cell standby recovery. A true second result proves that
// the recovery reservation deleted the observed member before lease expiry.
// The caller supplies the source transport failure policy.
func (s *Store) ApplyFailoverAfterProbe(ctx context.Context, plan mesh.TopologyPlan,
	source LeasedMemberObservation, target mesh.Identity,
) (mesh.Topology, bool, error) {
	if source.store != s || source.Member != source.boundMember || source.revision <= 0 || source.leaseID == 0 ||
		source.cluster == 0 || source.leaseRevision <= 0 {
		return mesh.Topology{}, false, ErrFenced
	}
	result, err := s.runStandbyRecovery(ctx, plan, source.boundMember.Node, target, &source)
	if err != nil {
		return result, false, err
	}
	key := s.topologyReceiptKey(result.ChangeID)
	read, cluster, err := s.readStandbyProbeKeys(ctx, key)
	if err != nil || cluster != source.cluster {
		// Topology is already acknowledged. A missing observation only
		// loses evidence for the early fence.
		return result, false, nil
	}
	var receipt topologyReceipt
	if row := read.values[key]; row.Key == "" || json.Unmarshal(row.Data, &receipt) != nil {
		return result, false, nil
	}
	confirmed := !receipt.Canceled && receipt.ExpectedVersion == plan.ExpectedVersion && receipt.Result.ChangeID == result.ChangeID &&
		receipt.FailedNode == source.boundMember.Node && receipt.EarlyFence != nil && *receipt.EarlyFence == source.fence()
	return result, confirmed, nil
}

func (s *Store) readStandbyProbeKeys(ctx context.Context, keys ...string) (exactRead, uint64, error) {
	if !s.hasStickyMotionPageStandby() || s.motionPages == nil || !s.motionPages.wireV2 || s.motionPages.baseGuardPrefix == "" {
		return exactRead{}, 0, ErrPlacementMode
	}
	backend, ok := s.motionPages.raw.(authoritykv.IdentifiedStore)
	if !ok {
		return exactRead{}, 0, ErrPlacementMode
	}
	snapshot, err := backend.GetManyWithIdentity(ctx, keys)
	if err != nil {
		return exactRead{}, 0, err
	}
	if snapshot.ClusterID == 0 || snapshot.Revision <= 0 {
		return exactRead{}, 0, authoritykv.ErrUnavailable
	}
	read := exactRead{kv: s.kv, values: make(map[string]authoritykv.Value, len(keys))}
	for _, key := range keys {
		read.values[key] = authoritykv.Value{}
	}
	for _, value := range snapshot.Values {
		previous, expected := read.values[value.Key]
		if !expected || previous.Key != "" || value.Revision <= 0 || value.Revision > snapshot.Revision {
			return exactRead{}, 0, authoritykv.ErrUnavailable
		}
		read.values[value.Key] = value
	}
	return read, snapshot.ClusterID, nil
}

func (s *Store) standbyControlRead(ctx context.Context, source *LeasedMemberObservation, keys ...string) (exactRead, error) {
	if source == nil {
		read := exactRead{kv: s.kv}
		err := read.load(ctx, keys...)
		return read, err
	}
	read, cluster, err := s.readStandbyProbeKeys(ctx, keys...)
	if err == nil && cluster != source.cluster {
		err = authoritykv.ErrClusterChanged
	}
	return read, err
}
