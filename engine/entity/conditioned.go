package entity

import "distributed_world_engine/engine/foundation"

// ReadAnchor identifies an authoritative source observation in one runtime
// domain. A runtime must reject anchors it cannot verify. Revision is the
// canonical entity revision. MembershipRevision and FenceDigest are zero for
// in-process worlds. FenceDigest binds the durable source incarnation without
// exposing its fencing token.
type ReadAnchor struct {
	Source             foundation.EntityID `json:"source"`
	Scope              [32]byte            `json:"scope"`
	Revision           uint64              `json:"revision"`
	Epoch              foundation.Epoch    `json:"epoch"`
	Node               foundation.NodeID   `json:"node,omitempty"`
	FenceDigest        [32]byte            `json:"fence_digest,omitzero"`
	MembershipRevision uint64              `json:"membership_revision,omitempty"`
	TopologyRevision   uint64              `json:"topology_revision"`
}

// ConditionedCommand applies one component mutation if the target version
// and the authoritative snapshot of a different source still match.
type ConditionedCommand struct {
	Source  ReadAnchor `json:"source"`
	Command Command    `json:"command"`
}

func (c ConditionedCommand) Validate() error {
	a, write := c.Source, c.Command
	if a.Source == 0 || a.Source == write.Target || a.Scope == ([32]byte{}) ||
		a.Revision == 0 || a.Epoch == 0 || a.TopologyRevision == 0 ||
		(a.Node == "") != (a.MembershipRevision == 0) ||
		(a.Node == "") != (a.FenceDigest == ([32]byte{})) ||
		(write.Kind != SetComponent && write.Kind != DeleteComponent) ||
		(write.ExpectedVersion == 0 && write.ExpectedViewVersion == 0) {
		return ErrInvalid
	}
	return write.Validate()
}
