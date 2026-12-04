package main

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

type diagnosticSection struct {
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"`
}

type diagnosticMetricReference struct {
	Name  string `json:"name"`
	Scope string `json:"scope"`
}

type diagnosticMetrics struct {
	diagnosticSection
	Samples      []v1.Metric                 `json:"samples"`
	Missing      []string                    `json:"missing,omitempty"`
	Stale        []diagnosticMetricReference `json:"stale,omitempty"`
	ClockAhead   []diagnosticMetricReference `json:"clockAhead,omitempty"`
	Unverifiable int                         `json:"unverifiable,omitempty"`
}

type diagnosticTopology struct {
	diagnosticSection
	Snapshot *v1.TopologyReport `json:"snapshot,omitempty"`
}

type diagnosticStorage struct {
	diagnosticSection
	Snapshot *v1.StorageReport `json:"snapshot,omitempty"`
}

type diagnosticReport struct {
	SchemaVersion string             `json:"schemaVersion"`
	InstanceID    string             `json:"instanceId"`
	WorldID       foundation.WorldID `json:"worldId"`
	SpaceID       foundation.SpaceID `json:"spaceId"`
	WorkerID      foundation.NodeID  `json:"workerId,omitempty"`
	NodeID        foundation.NodeID  `json:"nodeId,omitempty"`
	NodeRole      string             `json:"nodeRole,omitempty"`
	EngineVersion string             `json:"engineVersion,omitempty"`
	Mode          string             `json:"mode"`
	CollectedAt   time.Time          `json:"collectedAt"`
	MaxAgeMS      int64              `json:"maxAgeMs"`
	Metrics       diagnosticMetrics  `json:"metrics"`
	Topology      diagnosticTopology `json:"topology"`
	Storage       diagnosticStorage  `json:"storage"`
}

func collectDiagnosticReport(ctx context.Context, client *v1.Client, caps v1.Capabilities, world foundation.WorldID,
	space foundation.SpaceID, maxAge time.Duration,
) (diagnosticReport, error) {
	out := diagnosticReport{
		SchemaVersion: v1.Version, InstanceID: caps.InstanceID, WorldID: world, SpaceID: space,
		NodeRole: caps.NodeRole, NodeID: caps.NodeID, WorkerID: caps.WorkerID, EngineVersion: caps.EngineVersion,
		Mode: caps.Mode, MaxAgeMS: maxAge.Milliseconds(),
		Topology: diagnosticTopology{diagnosticSection: diagnosticResult(v1.ErrUnsupported, false)},
		Storage:  diagnosticStorage{diagnosticSection: diagnosticResult(v1.ErrUnsupported, false)},
	}
	samples, metricErr := client.Diagnostics(ctx, world, space)
	if slices.Contains(caps.Queries, v1.ClusterTopologyQuery) {
		topology, err := client.Topology(ctx, world, space)
		nodeID := cmp.Or(caps.WorkerID, caps.NodeID)
		if err == nil && (topology.Nodes[0].InstanceID != caps.InstanceID || nodeID != "" && topology.Nodes[0].ID != nodeID) {
			err = v1.ErrNotFound
		}
		out.Topology.diagnosticSection = diagnosticResult(err, topology.Partial)
		if err == nil {
			out.Topology.Snapshot = &topology
		}
	}
	if slices.Contains(caps.Queries, "storage-status") {
		storage, err := client.Storage(ctx, world, space)
		if err == nil && (storage.InstanceID != caps.InstanceID || storage.WorkerID != caps.WorkerID) {
			err = v1.ErrNotFound
		}
		out.Storage.diagnosticSection = diagnosticResult(err, storage.Partial || storage.Divergent)
		if err == nil {
			out.Storage.Snapshot = &storage
		}
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		return diagnosticReport{}, ctx.Err()
	}
	out.CollectedAt = time.Now().UTC()
	out.Metrics = diagnosticMetricSamples(samples, metricErr, caps, out.CollectedAt, maxAge)
	return out, nil
}

func diagnosticMetricSamples(samples []v1.Metric, err error, caps v1.Capabilities, now time.Time, maxAge time.Duration) diagnosticMetrics {
	out := diagnosticMetrics{Samples: make([]v1.Metric, 0, len(samples))}
	if err != nil {
		out.diagnosticSection = diagnosticResult(err, false)
		return out
	}
	seen := make(map[string]bool, len(samples))
	for _, sample := range samples {
		if sample.InstanceID != caps.InstanceID || sample.SampledAt.IsZero() {
			out.Unverifiable++
			continue
		}
		seen[sample.Name] = true
		out.Samples = append(out.Samples, sample)
		ref := diagnosticMetricReference{Name: sample.Name, Scope: sample.Scope}
		if age := now.Sub(sample.SampledAt); age > maxAge {
			out.Stale = append(out.Stale, ref)
		} else if age < 0 {
			out.ClockAhead = append(out.ClockAhead, ref)
		}
	}
	for _, name := range caps.Diagnostics {
		if !seen[name] {
			out.Missing = append(out.Missing, name)
			seen[name] = true
		}
	}
	out.diagnosticSection = diagnosticResult(nil, len(out.Stale)+len(out.ClockAhead)+len(out.Missing)+out.Unverifiable != 0)
	return out
}

func diagnosticResult(err error, partial bool) diagnosticSection {
	switch {
	case err == nil && partial:
		return diagnosticSection{Status: "partial"}
	case err == nil:
		return diagnosticSection{Status: "reported"}
	case errors.Is(err, v1.ErrUnsupported):
		return diagnosticSection{Status: "unsupported"}
	case errors.Is(err, v1.ErrForbidden):
		return diagnosticSection{Status: "unavailable", Reason: "permission_denied"}
	case errors.Is(err, v1.ErrUnauthenticated):
		return diagnosticSection{Status: "unavailable", Reason: "unauthenticated"}
	case errors.Is(err, context.DeadlineExceeded):
		return diagnosticSection{Status: "unavailable", Reason: "timeout"}
	case errors.Is(err, v1.ErrNotFound):
		return diagnosticSection{Status: "unavailable", Reason: "scope_unavailable"}
	default:
		return diagnosticSection{Status: "unavailable", Reason: "read_failed"}
	}
}
