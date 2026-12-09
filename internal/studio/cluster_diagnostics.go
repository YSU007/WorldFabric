package studio

import (
	"context"
	"net/http"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

// The diagnostic request uses an already proven cluster roster. Each Worker
// response is checked against that worker's original generation.
type scopedCluster struct {
	*Cluster
	roster []v1.Capabilities
}

func (c *scopedCluster) Capabilities(ctx context.Context) (v1.Capabilities, error) {
	if err := ctx.Err(); err != nil {
		return v1.Capabilities{}, err
	}
	return clusterCapabilities(c.roster), nil
}

func (c *scopedCluster) Events(ctx context.Context, q v1.EventQuery) (v1.EventPage, error) {
	return c.Cluster.events(ctx, c.roster, q)
}

func (c *scopedCluster) Trace(ctx context.Context, q v1.TraceQuery) (v1.TraceReport, error) {
	return c.Cluster.trace(ctx, c.roster, q)
}

func (c *scopedCluster) Diagnostics(ctx context.Context, world foundation.WorldID, space foundation.SpaceID) ([]v1.Metric, error) {
	if world != c.roster[0].WorldID || space != c.roster[0].Spaces[0].ID {
		return nil, v1.ErrNotFound
	}
	parts, err := gather(ctx, c.sources, func(i int, backend v1.Backend) ([]v1.Metric, error) {
		cap := c.roster[i]
		probe, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
		defer cancel()
		if client, ok := backend.(*v1.Client); ok {
			backend = client.WithInstance(cap.InstanceID)
		}
		rows, err := backend.Diagnostics(probe, world, space)
		if err != nil {
			return nil, err
		}
		for _, metric := range rows {
			if metric.Scope != string(cap.WorkerID) || metric.InstanceID != cap.InstanceID || metric.SampledAt.IsZero() {
				return nil, v1.ErrUnavailable
			}
		}
		return rows, nil
	})
	if err != nil {
		return nil, err
	}
	var metrics []v1.Metric
	for _, part := range parts {
		if part.err == nil {
			metrics = append(metrics, part.value...)
		}
	}
	if len(metrics) == 0 {
		return nil, v1.ErrUnavailable
	}
	return metrics, nil
}

func missingMetricWorkers(source v1.Backend, metrics []v1.Metric) []foundation.NodeID {
	missing := []foundation.NodeID{}
	if group, ok := source.(*DiagnosticGroup); ok {
		source = group.Backend
	}
	if cluster, ok := source.(*scopedCluster); ok {
		type workerGeneration struct {
			worker, instance string
		}
		seen := make(map[workerGeneration]bool, len(cluster.roster))
		for _, metric := range metrics {
			seen[workerGeneration{metric.Scope, metric.InstanceID}] = true
		}
		for _, cap := range cluster.roster {
			if len(cap.Diagnostics) != 0 && !seen[workerGeneration{string(cap.WorkerID), cap.InstanceID}] {
				missing = append(missing, cap.WorkerID)
			}
		}
	}
	return missing
}

func (s *Server) diagnosticSource(r *http.Request) (v1.Backend, error) {
	state, backend := s.active()
	if s.productionConnection != "" {
		source, err := s.selected(r)
		if err != nil || s.productionObserverSources == nil {
			return source, err
		}
		group := *s.productionObserverSources
		group.Backend = source
		group.observerMetricsOnly = true
		return &group, nil
	}
	if state.InstanceID != "" {
		return s.selected(r)
	}
	cluster, _ := backend.(*Cluster)
	group, _ := backend.(*DiagnosticGroup)
	if group != nil {
		cluster, _ = group.Backend.(*Cluster)
	}
	if cluster == nil {
		return s.selected(r)
	}
	instances := r.URL.Query()["instance"]
	if len(instances) != 1 || instances[0] == "" || len(instances[0]) > 128 {
		return nil, v1.ErrBadQuery
	}
	roster, err := cluster.observationRoster(r.Context(), instances[0])
	if err != nil {
		return nil, err
	}
	scoped := &scopedCluster{Cluster: cluster, roster: roster}
	if group != nil {
		return &DiagnosticGroup{Backend: scoped, configured: group.configured, observed: group.observed}, nil
	}
	return scoped, nil
}
