// Package gateway exposes emitted Gateway diagnostics through Management v1.
package gateway

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"runtime/debug"
	"strconv"
	"time"

	"distributed_world_engine/engine/foundation"
	gatesvc "distributed_world_engine/internal/gateway"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/telemetry"
	"distributed_world_engine/management/internal/eventread"
	"distributed_world_engine/management/internal/processmetrics"
	"distributed_world_engine/management/internal/traceread"
	v1 "distributed_world_engine/management/v1"
)

type Backend struct {
	gateway   *gatesvc.Gateway
	ingress   *profilemesh.Runtime
	id        foundation.NodeID
	instance  string
	world     foundation.WorldID
	space     foundation.SpaceID
	bounds    foundation.Bounds
	profile   string
	revision  string
	telemetry *telemetry.Telemetry
}

func New(node *gatesvc.Gateway, id foundation.NodeID, scope gatesvc.MeshScope, bounds foundation.Bounds, profile string, capture *telemetry.Telemetry) (*Backend, error) {
	if node == nil || !node.HasObservationEvents() || id == "" || len(id) > 128 || scope.World == "" || scope.Space == "" || !bounds.Valid() {
		return nil, v1.ErrBadQuery
	}
	var incarnation [16]byte
	if _, err := rand.Read(incarnation[:]); err != nil {
		return nil, err
	}
	var revision string
	if info, ok := debug.ReadBuildInfo(); ok {
		revision = info.Main.Version
		for _, setting := range info.Settings {
			if setting.Key == "vcs.revision" {
				revision = setting.Value
			}
		}
	}
	return &Backend{gateway: node, id: id, instance: hex.EncodeToString(incarnation[:]),
		world: scope.World, space: scope.Space, bounds: bounds, profile: profile, revision: revision, telemetry: capture}, nil
}

// SetMeshIngress configures the optional Mesh health source before serving.
func (b *Backend) SetMeshIngress(runtime *profilemesh.Runtime) {
	b.ingress = runtime
}

// InstanceID is the stable identity of this Management process.
func (b *Backend) InstanceID() string { return b.instance }

func (b *Backend) Capabilities(ctx context.Context) (v1.Capabilities, error) {
	if err := ctx.Err(); err != nil {
		return v1.Capabilities{}, err
	}
	caps := v1.Capabilities{APIVersion: v1.Version, EngineVersion: b.revision, InstanceID: b.instance, WorldID: b.world,
		NodeID: b.id, NodeRole: "gateway", Mode: "gateway", Profile: b.profile,
		Permissions: []string{"diagnostics"}, Queries: []string{v1.ClusterTopologyQuery, "native-events", "native-event-watch"},
		Diagnostics:  append([]string{"gateway.sessions"}, processmetrics.Names()...),
		EventSources: []foundation.NodeID{b.id},
		EventTypes: []string{runtimeevents.ObserverCreated, runtimeevents.ObserverClosed, runtimeevents.ObserverResynced,
			runtimeevents.AOIEntered, runtimeevents.AOILeft},
		Control: []string{}, Limits: []string{"Gateway events describe committed player projections."},
		Spaces: []v1.Space{{ID: b.space, Bounds: b.bounds, Cadence: "on observation", Cells: []v1.Cell{}, Layers: []string{}}},
	}
	caps.Diagnostics = append(caps.Diagnostics, processmetrics.NetworkNames(b.telemetry)...)
	if b.telemetry.ManagementTracesEnabled() {
		caps.Queries = append(caps.Queries, "trace-query")
	}
	return caps, nil
}

func (b *Backend) Topology(ctx context.Context, world foundation.WorldID, space foundation.SpaceID) (v1.TopologyReport, error) {
	if err := ctx.Err(); err != nil {
		return v1.TopologyReport{}, err
	}
	if b.world != world || b.space != space {
		return v1.TopologyReport{}, v1.ErrNotFound
	}
	var health *v1.IngressHealth
	if b.ingress != nil {
		if sample, ok := b.ingress.InspectIngressHealth(ctx); ok {
			health = &v1.IngressHealth{Configured: sample.Configured, Probed: sample.Probed,
				Reachable: sample.Reachable, SampledAt: sample.SampledAt.UTC()}
		}
	}
	if err := ctx.Err(); err != nil {
		return v1.TopologyReport{}, err
	}
	now := time.Now().UTC()
	node := v1.TopologyNode{ID: b.id, Role: "gateway", Connection: "connected",
		InstanceID: b.instance, EngineVersion: b.revision, SampledAt: &now, IngressHealth: health}
	if b.gateway.HasMeshIngress() {
		node.RoutingMode = v1.RoutingMeshIngress
	}
	return v1.TopologyReport{WorldID: world, SpaceID: space, AssignmentSource: "unavailable", Partial: true,
		CollectedAt: now, Cells: []v1.Cell{}, Nodes: []v1.TopologyNode{node}}, nil
}

func (b *Backend) Snapshot(context.Context, v1.Query) (v1.Snapshot, error) {
	return v1.Snapshot{}, v1.ErrUnsupported
}

func (b *Backend) Entity(context.Context, foundation.WorldID, foundation.SpaceID, foundation.EntityID) (v1.Detail, error) {
	return v1.Detail{}, v1.ErrUnsupported
}

func (b *Backend) Diagnostics(ctx context.Context, world foundation.WorldID, space foundation.SpaceID) ([]v1.Metric, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b.world != world || b.space != space {
		return nil, v1.ErrNotFound
	}
	values := []v1.Metric{{
		Name: "gateway.sessions", Scope: string(b.id), Unit: "session", Type: "gauge",
		Value: strconv.Itoa(b.gateway.SessionCount()), Source: "gateway", SampledAt: time.Now().UTC(),
	}}
	values = processmetrics.Append(values, string(b.id))
	values = processmetrics.AppendNetwork(values, string(b.id), b.telemetry)
	for i := range values {
		values[i].InstanceID = b.instance
	}
	return values, nil
}

func (b *Backend) Events(ctx context.Context, q v1.EventQuery) (v1.EventPage, error) {
	return eventread.Read(ctx, q, eventread.Source{World: b.world, Space: b.space, ID: string(b.id),
		Generation: b.instance, Instance: b.instance}, func(cursor runtimeevents.Cursor, limit int, filter runtimeevents.Filter, command string) runtimeevents.Page {
		filter.OperationID = command
		return b.gateway.InspectObservationEvents(cursor, limit, filter)
	}, nil)
}

func (b *Backend) Trace(ctx context.Context, q v1.TraceQuery) (v1.TraceReport, error) {
	return traceread.Read(ctx, b.telemetry, q, traceread.Source{
		ID: b.id, Role: "gateway", World: b.world, Space: b.space, Generation: b.instance,
	})
}
