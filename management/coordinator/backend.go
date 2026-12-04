// Package coordinator adapts the actual directory service to Management v1.
package coordinator

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"runtime/debug"
	"strconv"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/meshdir"
	"distributed_world_engine/internal/telemetry"
	"distributed_world_engine/management/internal/processmetrics"
	"distributed_world_engine/management/internal/traceread"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

type Backend struct {
	directory *meshdir.Directory
	world     foundation.WorldID
	space     foundation.SpaceID
	bounds    foundation.Bounds
	chunkSize float64
	id        foundation.NodeID
	instance  string
	revision  string
	telemetry *telemetry.Telemetry
}

func New(directory *meshdir.Directory, config mesh.Config, id foundation.NodeID, capture *telemetry.Telemetry) (*Backend, error) {
	if directory == nil || id == "" || len(id) > 128 || config.World == "" || config.Space == "" {
		return nil, v1.ErrBadQuery
	}
	var generation [16]byte
	if _, err := rand.Read(generation[:]); err != nil {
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
	return &Backend{directory: directory, world: config.World, space: config.Space, bounds: config.Bounds,
		chunkSize: config.ChunkSize, id: id, instance: hex.EncodeToString(generation[:]),
		revision: revision, telemetry: capture}, nil
}

// InstanceID is the stable identity of this Management process.
func (b *Backend) InstanceID() string { return b.instance }

func (b *Backend) Capabilities(ctx context.Context) (v1.Capabilities, error) {
	if err := ctx.Err(); err != nil {
		return v1.Capabilities{}, err
	}
	out := v1.Capabilities{APIVersion: v1.Version, EngineVersion: b.revision, InstanceID: b.instance,
		WorldID: b.world, NodeID: b.id, NodeRole: "coordinator", Mode: "coordinator", Profile: "unreported",
		Permissions: []string{"diagnostics"}, Queries: []string{v1.ClusterTopologyQuery}, Control: []string{},
		Diagnostics: append([]string{"coordinator.directory.configured_nodes", "coordinator.directory.registered_nodes",
			"coordinator.directory.grants"}, processmetrics.Names()...), EventTypes: []string{},
		Spaces: []v1.Space{{ID: b.space, Bounds: b.bounds, ChunkSize: b.chunkSize,
			Cadence: "on management query", Cells: []v1.Cell{}, Layers: []string{}}},
		Limits: []string{"Directory registrations describe Coordinator state. Runtime authority comes from the world backend."},
	}
	out.Diagnostics = append(out.Diagnostics, processmetrics.NetworkNames(b.telemetry)...)
	if b.telemetry.ManagementTracesEnabled() {
		out.Queries = append(out.Queries, "trace-query")
	}
	return out, nil
}

func (b *Backend) Snapshot(context.Context, v1.Query) (v1.Snapshot, error) {
	return v1.Snapshot{}, v1.ErrUnsupported
}

func (b *Backend) Entity(context.Context, foundation.WorldID, foundation.SpaceID, foundation.EntityID) (v1.Detail, error) {
	return v1.Detail{}, v1.ErrUnsupported
}

func (b *Backend) Diagnostics(ctx context.Context, world foundation.WorldID, space foundation.SpaceID) ([]v1.Metric, error) {
	if err := b.checkScope(ctx, world, space); err != nil {
		return nil, err
	}
	sample := b.directory.Inspect(0)
	now := time.Now().UTC()
	metric := func(name, unit string, value int) v1.Metric {
		return v1.Metric{Name: name, Scope: string(b.id), Unit: unit, Type: "gauge", Value: strconv.Itoa(value),
			Source: "coordinator.directory", SampledAt: now, InstanceID: b.instance}
	}
	out := processmetrics.Append([]v1.Metric{
		metric("coordinator.directory.configured_nodes", "node", sample.Configured),
		metric("coordinator.directory.registered_nodes", "node", sample.Registered),
		metric("coordinator.directory.grants", "grant", sample.Grants),
	}, string(b.id))
	out = processmetrics.AppendNetwork(out, string(b.id), b.telemetry)
	for i := range out {
		out[i].InstanceID = b.instance
	}
	return out, nil
}

func (b *Backend) Topology(ctx context.Context, world foundation.WorldID, space foundation.SpaceID) (v1.TopologyReport, error) {
	if err := b.checkScope(ctx, world, space); err != nil {
		return v1.TopologyReport{}, err
	}
	sample := b.directory.Inspect(v1.MaxTopologyCells)
	if sample.Registered > v1.MaxTopologyCells {
		return v1.TopologyReport{}, v1.ErrBudget
	}
	now := time.Now().UTC()
	report := v1.TopologyReport{WorldID: world, SpaceID: space, CollectedAt: now,
		AssignmentSource: "unavailable", Partial: true, Cells: []v1.Cell{},
		Nodes: []v1.TopologyNode{{ID: b.id, Role: "coordinator", Connection: "connected", Ready: &sample.Ready,
			InstanceID: b.instance, EngineVersion: b.revision, SampledAt: &now}},
		Links: make([]v1.TopologyLink, 0, len(sample.Members)),
	}
	for _, worker := range sample.Members {
		report.Links = append(report.Links, v1.TopologyLink{From: worker, To: b.id, Kind: "directory.registration"})
	}
	return report, nil
}

func (b *Backend) Trace(ctx context.Context, q v1.TraceQuery) (v1.TraceReport, error) {
	return traceread.Read(ctx, b.telemetry, q, traceread.Source{ID: b.id, Role: "coordinator",
		World: b.world, Space: b.space, Generation: b.instance})
}

func (b *Backend) checkScope(ctx context.Context, world foundation.WorldID, space foundation.SpaceID) error {
	if world != b.world || space != b.space {
		return v1.ErrNotFound
	}
	return ctx.Err()
}
