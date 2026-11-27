package mesh

import (
	"encoding/hex"

	"distributed_world_engine/engine/foundation"
)

const (
	LeasedReplicaPath       = "/internal/v5/replica/leased"
	ReleaseReplicaLeasePath = "/internal/v5/replica/release"
	ReplicaLeaseLimitCode   = "replica_lease_limit"
	ReplicaLeaseStaleCode   = "replica_lease_stale"
)

// ReplicaLeaseScope identifies a requester's hold on one supplier and layout.
// A fresh requester-side region uses a fresh ID. The deadline bounds how
// long its in-flight requests can still reach the supplier after release.
type ReplicaLeaseScope struct {
	World            foundation.WorldID `json:"world"`
	Space            foundation.SpaceID `json:"space"`
	LeaseID          string             `json:"lease_id"`
	Requester        Identity           `json:"requester"`
	Supplier         Identity           `json:"supplier"`
	TopologyVersion  uint64             `json:"topology_version"`
	TopologyRevision int64              `json:"topology_revision"`
	ValidUntilUnixMS int64              `json:"valid_until_unix_ms"`
}

func (s ReplicaLeaseScope) Valid() bool {
	if len(s.LeaseID) != 32 || s.TopologyVersion == 0 || s.TopologyRevision < 0 || s.ValidUntilUnixMS <= 0 ||
		s.Requester.Node == "" || s.Requester.Incarnation == "" ||
		s.Supplier.Node == "" || s.Supplier.Incarnation == "" || s.Requester.Node == s.Supplier.Node {
		return false
	}
	_, err := hex.DecodeString(s.LeaseID)
	return err == nil
}

// LeasedReplicaRequest carries the replicated shape and existing feed cursor.
// The shape is bound on the first successful request and remains immutable
// for the lifetime of this lease. The response is an ordinary ReplicaFrame.
type LeasedReplicaRequest struct {
	ReplicaLeaseScope
	Replica ReplicaRequest `json:"replica"`
}
