package studio

import (
	"context"
	"net/http"
	"slices"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

type scopedStorage interface {
	storage(context.Context, string, foundation.WorldID, foundation.SpaceID) (v1.StorageReport, error)
}

func (c *Cluster) storage(ctx context.Context, instance string, world foundation.WorldID, space foundation.SpaceID) (v1.StorageReport, error) {
	roster, err := c.observationRoster(ctx, instance)
	if err != nil {
		return v1.StorageReport{}, err
	}
	if roster[0].WorldID != world || roster[0].Spaces[0].ID != space {
		return v1.StorageReport{}, v1.ErrNotFound
	}
	supported := false
	for i, cap := range roster {
		source, ok := c.source(i, roster).(v1.StorageReader)
		if !ok || !slices.Contains(cap.Queries, "storage-status") {
			continue
		}
		supported = true
		check, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		out, err := source.Storage(check, world, space)
		cancel()
		if ctx.Err() != nil {
			return v1.StorageReport{}, ctx.Err()
		}
		if err == nil && out.WorkerID == cap.WorkerID && out.InstanceID == cap.InstanceID {
			return out, nil
		}
	}
	if !supported {
		return v1.StorageReport{}, v1.ErrUnsupported
	}
	return v1.StorageReport{}, v1.ErrUnavailable
}

func (g *DiagnosticGroup) storage(ctx context.Context, instance string, world foundation.WorldID, space foundation.SpaceID) (v1.StorageReport, error) {
	return storageForInstance(ctx, g.Backend, instance, world, space)
}

func storageForInstance(ctx context.Context, backend v1.Backend, instance string, world foundation.WorldID, space foundation.SpaceID) (v1.StorageReport, error) {
	if cluster, ok := backend.(scopedStorage); ok {
		return cluster.storage(ctx, instance, world, space)
	}
	reader, ok := backend.(v1.StorageReader)
	if !ok {
		return v1.StorageReport{}, v1.ErrUnsupported
	}
	report, err := reader.Storage(ctx, world, space)
	if err != nil {
		return v1.StorageReport{}, err
	}
	if report.InstanceID != instance {
		return v1.StorageReport{}, v1.ErrNotFound
	}
	return report, nil
}

func (s *Server) getStorage(w http.ResponseWriter, r *http.Request) {
	world, space, err := v1.ParseScope(r.URL.Query())
	instance := r.URL.Query().Get("instance")
	if err != nil || instance == "" || len(instance) > 128 {
		v1.WriteError(w, v1.ErrBadQuery)
		return
	}
	_, source := s.active()
	if source == nil {
		v1.WriteError(w, v1.ErrUnavailable)
		return
	}
	out, err := storageForInstance(r.Context(), source, instance, world, space)
	write(w, out, err)
}
