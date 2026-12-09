// Package gateway exposes emitted Gateway diagnostics through Management v1.
package gateway

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"runtime/debug"
	"slices"
	"strconv"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	gatesvc "distributed_world_engine/internal/gateway"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/telemetry"
	"distributed_world_engine/management/internal/debugobs"
	"distributed_world_engine/management/internal/eventread"
	"distributed_world_engine/management/internal/processmetrics"
	"distributed_world_engine/management/internal/traceread"
	v1 "distributed_world_engine/management/v1"
)

type Backend struct {
	gateway         *gatesvc.Gateway
	ingress         *profilemesh.Runtime
	id              foundation.NodeID
	instance        string
	world           foundation.WorldID
	space           foundation.SpaceID
	bounds          foundation.Bounds
	profile         string
	revision        string
	telemetry       *telemetry.Telemetry
	debugObservers  *debugobs.Registry
	debugMaximum    float64
	debugID         atomic.Uint64
	debugUpdates    atomic.Uint64
	debugRejections atomic.Uint64
	debugJournal    *runtimeevents.Journal
	debugGeneration string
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
		Permissions: []string{"diagnostics"}, Queries: []string{v1.ClusterTopologyQuery, v1.PlayerObserverEventQuery, "native-events", "native-event-watch"},
		Diagnostics:  append([]string{"gateway.sessions"}, processmetrics.Names()...),
		EventSources: []foundation.NodeID{b.id},
		EventTypes: []string{runtimeevents.ObserverCreated, runtimeevents.ObserverClosed, runtimeevents.ObserverResynced,
			runtimeevents.AOIEntered, runtimeevents.AOILeft},
		Control: []string{}, Limits: []string{"Gateway events describe committed player projections."},
		Spaces: []v1.Space{{ID: b.space, Bounds: b.bounds, Cadence: "on observation", Cells: []v1.Cell{}, Layers: []string{},
			PlayerObserverEventSources: []foundation.NodeID{b.id}}},
	}
	if b.DebugObserverControlEnabled() {
		caps.Queries = append(caps.Queries, v1.DebugObserversQuery, v1.DebugObserverDensityQuery, v1.DebugObserverPeriodicQuery, v1.DebugObserverTargetQuery, v1.DebugObserverComparisonQuery, v1.DebugObserverEventQuery)
		caps.Control = append(caps.Control, v1.DebugObserverControlAction)
		caps.Spaces[0].DebugObservers = true
		caps.Diagnostics = append(caps.Diagnostics, v1.DebugObserversOpenMetric, v1.DebugObserverUpdatesMetric, v1.DebugObserverRejectionsMetric)
		for _, kind := range []string{runtimeevents.ObserverConfigurationChanged, runtimeevents.ObserverConfigurationRejected,
			runtimeevents.ObserverEnabled, runtimeevents.ObserverDisabled, runtimeevents.ObserverMembershipChanged} {
			caps.EventTypes = append(caps.EventTypes, kind)
		}
		caps.Limits = append(caps.Limits, "Mesh Debug Observers retain authorized public Runtime samples for five minutes.")
	}
	if b.PlayerObserverControlEnabled() {
		caps.Control = append(caps.Control, v1.PlayerObserverControlAction)
		caps.PlayerObserverRequestRetries = b.gateway.SupportsPlayerObserverRetries()
		if !b.DebugObserverControlEnabled() {
			caps.EventTypes = append(caps.EventTypes, runtimeevents.ObserverConfigurationChanged, runtimeevents.ObserverConfigurationRejected)
		}
	}
	if b.gateway.PlayerObserverInspector() != nil {
		caps.Queries = append(caps.Queries, v1.PlayerObserverQuery)
		caps.Spaces[0].PlayerObservers = true
		if b.gateway.HasPlayerObserverSamples() {
			caps.Queries = append(caps.Queries, v1.PlayerObserverMembershipQuery)
			if b.ingress != nil {
				caps.Queries = append(caps.Queries, v1.PlayerObserverDensityQuery)
			}
		}
		caps.Limits = append(caps.Limits, "Player Observer configuration describes the current Gateway Profile session.")
	}
	caps.Diagnostics = append(caps.Diagnostics, processmetrics.NetworkNames(b.telemetry)...)
	if b.telemetry.ManagementTracesEnabled() {
		caps.Queries = append(caps.Queries, "trace-query")
	}
	if slices.Contains(caps.Queries, v1.PlayerObserverDensityQuery) || slices.Contains(caps.Queries, v1.DebugObserverDensityQuery) {
		caps.Queries = append(caps.Queries, v1.ObserverDensityRegionQuery)
	}
	return caps, nil
}

func (b *Backend) PlayerObserver(ctx context.Context, world foundation.WorldID, space foundation.SpaceID, id foundation.EntityID) (v1.PlayerObserver, error) {
	if world != b.world || space != b.space {
		return v1.PlayerObserver{}, v1.ErrNotFound
	}
	source := b.gateway.PlayerObserverInspector()
	if source == nil {
		return v1.PlayerObserver{}, v1.ErrUnsupported
	}
	configuration, err := source.InspectPlayerObserver(ctx, id)
	if err != nil {
		return v1.PlayerObserver{}, playerObserverError(err)
	}
	out := v1.PlayerObserver{
		ControlScope:  v1.ControlScope{InstanceID: b.instance, WorldID: b.world, SpaceID: b.space},
		Configuration: configuration,
	}
	if sample, ok := b.gateway.PlayerObserverSample(ctx, id); ok {
		out.Membership = v1.PlayerObserverMembershipFromSample(sample)
	}
	return out, nil
}

func (b *Backend) PlayerObserverControlEnabled() bool {
	return b.gateway.HasPlayerObserverControl()
}

func (b *Backend) ManagePlayerObserver(ctx context.Context, target v1.ControlScope, command v1.PlayerObserverCommand) (v1.PlayerObserver, error) {
	if err := command.Validate(); err != nil {
		return v1.PlayerObserver{}, err
	}
	if target.InstanceID != b.instance || target.WorldID != b.world || target.SpaceID != b.space {
		return v1.PlayerObserver{}, v1.ErrNotFound
	}
	if !b.PlayerObserverControlEnabled() {
		return v1.PlayerObserver{}, v1.ErrUnsupported
	}
	result, err := b.gateway.ConfigurePlayerObserver(b.telemetry.WithWorkerTracing(ctx), command.ConfigurationRequest())
	if err != nil {
		return v1.PlayerObserver{}, playerObserverError(err)
	}
	return v1.PlayerObserver{ControlScope: target, Configuration: result.Configuration, Replayed: result.Replayed}, nil
}

func playerObserverError(err error) error {
	switch {
	case errors.Is(err, entity.ErrNotFound):
		return v1.ErrNotFound
	case errors.Is(err, profile.ErrInput):
		return v1.ErrBadQuery
	case errors.Is(err, profile.ErrDenied):
		return v1.ErrForbidden
	case errors.Is(err, profile.ErrConflict):
		return v1.ErrConflict
	case errors.Is(err, profile.ErrConfigurationRetryUnsupported):
		return v1.ErrUnsupported
	case errors.Is(err, profile.ErrCapacity):
		return v1.ErrBudget
	default:
		return err
	}
}

var _ v1.PlayerObserverControlBackend = (*Backend)(nil)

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
	if b.DebugObserverControlEnabled() {
		var err error
		values, err = b.appendDebugObserverMetrics(ctx, values)
		if err != nil {
			return nil, err
		}
	}
	values = processmetrics.Append(values, string(b.id))
	values = processmetrics.AppendNetwork(values, string(b.id), b.telemetry)
	for i := range values {
		values[i].InstanceID = b.instance
	}
	return values, nil
}

func (b *Backend) Events(ctx context.Context, q v1.EventQuery) (v1.EventPage, error) {
	if q.DebugObserverID != 0 {
		return b.debugObserverEvents(ctx, q)
	}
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
