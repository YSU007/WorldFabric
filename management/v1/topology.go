package v1

import (
	"context"
	"net/http"
	"time"

	"distributed_world_engine/engine/foundation"
)

const MaxTopologyCells = 512

const (
	RoutingEntityAuthority = "entity-authority"
	RoutingMeshIngress     = "mesh-ingress"

	RecoveryAuthorityReattached   = "authority-reattached"
	RecoveryManagementReconnected = "management-reconnected"
)

// ClusterTopologyQuery advertises a readable topology report for the endpoint.
const ClusterTopologyQuery = "cluster-topology"

type TopologyNode struct {
	ID            foundation.NodeID `json:"id"`
	Role          string            `json:"role"`
	RoutingMode   string            `json:"routingMode,omitempty"`
	Connection    string            `json:"connection"`
	Ready         *bool             `json:"ready,omitempty"`
	InstanceID    string            `json:"instanceId,omitempty"`
	EngineVersion string            `json:"engineVersion,omitempty"`
	SampledAt     *time.Time        `json:"sampledAt,omitempty"`
	Authority     *AuthorityCount   `json:"authority,omitempty"`
	Recovery      *TopologyRecovery `json:"recovery,omitempty"`
	IngressHealth *IngressHealth    `json:"ingressHealth,omitempty"`
}

type IngressHealth struct {
	Configured int       `json:"configured"`
	Probed     int       `json:"probed"`
	Reachable  int       `json:"reachable"`
	SampledAt  time.Time `json:"sampledAt"`
}

type TopologyRecovery struct {
	Kind string    `json:"kind"`
	At   time.Time `json:"at"`
}

type AuthorityCount struct {
	Entities        uint64    `json:"entities,string"`
	SampledAt       time.Time `json:"sampledAt"`
	TopologyVersion uint64    `json:"topologyVersion,string"`
}

type TopologyLink struct {
	From foundation.NodeID `json:"from"`
	To   foundation.NodeID `json:"to"`
	Kind string            `json:"kind"`
}

type WorkerRPCObservation struct {
	From             foundation.NodeID `json:"from"`
	To               foundation.NodeID `json:"to"`
	SourceInstanceID string            `json:"sourceInstanceId"`
	TargetInstanceID string            `json:"targetInstanceId"`
	Operation        string            `json:"operation"`
	AcknowledgedAt   time.Time         `json:"acknowledgedAt"`
}

type TopologyReport struct {
	WorldID             foundation.WorldID     `json:"worldId"`
	SpaceID             foundation.SpaceID     `json:"spaceId"`
	TopologyVersion     uint64                 `json:"topologyVersion,string"`
	AssignmentSource    string                 `json:"assignmentSource"`
	AssignmentSampledAt *time.Time             `json:"assignmentSampledAt,omitempty"`
	CollectedAt         time.Time              `json:"collectedAt"`
	Partial             bool                   `json:"partial"`
	Cells               []Cell                 `json:"cells"`
	Links               []TopologyLink         `json:"links,omitempty"`
	ObservedRPC         []WorkerRPCObservation `json:"observedRpc,omitempty"`
	Nodes               []TopologyNode         `json:"nodes"`
}

type TopologyReader interface {
	Topology(context.Context, foundation.WorldID, foundation.SpaceID) (TopologyReport, error)
}

func TopologyHandler(resolve func(*http.Request) (Backend, error)) http.HandlerFunc {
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
		reader, ok := backend.(TopologyReader)
		if !ok {
			WriteError(w, ErrUnsupported)
			return
		}
		report, err := reader.Topology(r.Context(), world, space)
		reply(w, report, err)
	}
}

func (c *Client) Topology(ctx context.Context, world foundation.WorldID, space foundation.SpaceID) (TopologyReport, error) {
	var out TopologyReport
	if err := c.get(ctx, "/topology", scope(world, space), &out); err != nil {
		return TopologyReport{}, err
	}
	if out.WorldID != world || out.SpaceID != space || len(out.Nodes) != 1 ||
		len(out.Cells) > MaxTopologyCells || len(out.Links) > MaxTopologyCells || len(out.ObservedRPC) > 32 || out.CollectedAt.IsZero() {
		return TopologyReport{}, ErrUnavailable
	}
	node := out.Nodes[0]
	if node.ID == "" || node.InstanceID == "" || node.Connection != "connected" ||
		node.SampledAt == nil || node.SampledAt.IsZero() {
		return TopologyReport{}, ErrUnavailable
	}
	switch node.Role {
	case "worker", "standby", "coordinator":
		if node.Ready == nil {
			return TopologyReport{}, ErrUnavailable
		}
	case "gateway":
		if out.AssignmentSource != "unavailable" {
			return TopologyReport{}, ErrUnavailable
		}
	default:
		return TopologyReport{}, ErrUnavailable
	}
	if node.RoutingMode != "" &&
		!(node.Role == "worker" && node.RoutingMode == RoutingEntityAuthority ||
			node.Role == "gateway" && node.RoutingMode == RoutingMeshIngress) {
		return TopologyReport{}, ErrUnavailable
	}
	if health := node.IngressHealth; health != nil &&
		(node.Role != "gateway" || node.RoutingMode != RoutingMeshIngress || health.Probed < 1 ||
			health.Probed > health.Configured || health.Reachable < 0 || health.Reachable > health.Probed ||
			health.SampledAt.IsZero() || health.SampledAt.After(out.CollectedAt)) {
		return TopologyReport{}, ErrUnavailable
	}
	if recovery := node.Recovery; recovery != nil &&
		(node.Role != "worker" || recovery.Kind != RecoveryAuthorityReattached || recovery.At.IsZero() || recovery.At.After(out.CollectedAt)) {
		return TopologyReport{}, ErrUnavailable
	}
	if count := node.Authority; count != nil &&
		(node.Role != "worker" || !*node.Ready || out.AssignmentSource != "durable" ||
			count.TopologyVersion != out.TopologyVersion || count.SampledAt.IsZero()) {
		return TopologyReport{}, ErrUnavailable
	}
	for _, link := range out.Links {
		if node.Role != "coordinator" || link.To != node.ID || link.From == "" || link.From == node.ID || link.Kind != "directory.registration" {
			return TopologyReport{}, ErrUnavailable
		}
	}
	for _, link := range out.ObservedRPC {
		if (node.Role != "worker" && node.Role != "standby") || link.From != node.ID || link.To == "" ||
			link.To == node.ID || link.SourceInstanceID != node.InstanceID || link.TargetInstanceID == "" ||
			len(link.Operation) == 0 || len(link.Operation) > 64 ||
			link.AcknowledgedAt.IsZero() || link.AcknowledgedAt.After(out.CollectedAt) {
			return TopologyReport{}, ErrUnavailable
		}
	}
	switch out.AssignmentSource {
	case "durable", "configured":
		if out.TopologyVersion == 0 || out.AssignmentSampledAt == nil || out.AssignmentSampledAt.IsZero() {
			return TopologyReport{}, ErrUnavailable
		}
	case "unavailable":
		if len(out.Cells) != 0 || out.TopologyVersion != 0 || !out.Partial {
			return TopologyReport{}, ErrUnavailable
		}
	default:
		return TopologyReport{}, ErrUnavailable
	}
	return out, nil
}
