package studio

import (
	"context"
	"errors"
	"slices"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

func (c *Cluster) BoundaryGhosts(ctx context.Context, world foundation.WorldID, space foundation.SpaceID,
	id foundation.EntityID,
) (v1.BoundaryGhosts, error) {
	return c.boundaryGhosts(ctx, world, space, id, "")
}

func (c productionClusterScope) BoundaryGhosts(ctx context.Context, world foundation.WorldID, space foundation.SpaceID,
	id foundation.EntityID,
) (v1.BoundaryGhosts, error) {
	return c.Cluster.boundaryGhosts(ctx, world, space, id, c.instance)
}

func (c *Cluster) boundaryGhosts(ctx context.Context, world foundation.WorldID, space foundation.SpaceID,
	id foundation.EntityID, instance string,
) (v1.BoundaryGhosts, error) {
	roster, err := c.roster(ctx)
	if err != nil {
		return v1.BoundaryGhosts{}, err
	}
	current := clusterID(roster)
	if (instance != "" && current != instance) || world != roster[0].WorldID || space != roster[0].Spaces[0].ID {
		return v1.BoundaryGhosts{}, v1.ErrNotFound
	}
	if !slices.ContainsFunc(roster, func(source v1.Capabilities) bool { return slices.Contains(source.Queries, v1.BoundaryGhostQuery) }) {
		return v1.BoundaryGhosts{}, v1.ErrUnsupported
	}
	gathered, err := gather(ctx, c.sources, func(i int, source v1.Backend) (v1.BoundaryGhosts, error) {
		if !slices.Contains(roster[i].Queries, v1.BoundaryGhostQuery) {
			return v1.BoundaryGhosts{}, v1.ErrUnsupported
		}
		if client, ok := source.(*v1.Client); ok {
			source = client.WithInstance(roster[i].InstanceID)
		}
		reader, ok := source.(v1.BoundaryGhostInspector)
		if !ok {
			return v1.BoundaryGhosts{}, v1.ErrUnsupported
		}
		result, err := reader.BoundaryGhosts(ctx, world, space, id)
		if err == nil && (result.InstanceID != roster[i].InstanceID || len(result.Sources) != 1 ||
			result.Sources[0].WorkerID != roster[i].WorkerID || result.EntityID != id) {
			return v1.BoundaryGhosts{}, v1.ErrUnavailable
		}
		return result, err
	})
	if err != nil {
		return v1.BoundaryGhosts{}, err
	}
	out := v1.BoundaryGhosts{InstanceID: current, WorldID: world, SpaceID: space, EntityID: id,
		Sources: make([]v1.BoundaryGhostSource, 0, len(roster)), Replicas: []v1.BoundaryGhost{}}
	for i, result := range gathered {
		if result.err != nil {
			status := "unavailable"
			if !slices.Contains(roster[i].Queries, v1.BoundaryGhostQuery) {
				status = "unsupported"
			}
			out.Sources = append(out.Sources, v1.BoundaryGhostSource{WorkerID: roster[i].WorkerID,
				InstanceID: roster[i].InstanceID, Status: status})
			continue
		}
		out.Sources = append(out.Sources, result.value.Sources[0])
		out.Replicas = append(out.Replicas, result.value.Replicas...)
	}
	return out, nil
}

func (c *Cluster) BoundaryGhostRegions(ctx context.Context, world foundation.WorldID, space foundation.SpaceID) (v1.BoundaryGhostRegions, error) {
	return c.boundaryGhostRegions(ctx, world, space, "")
}

func (c productionClusterScope) BoundaryGhostRegions(ctx context.Context, world foundation.WorldID, space foundation.SpaceID) (v1.BoundaryGhostRegions, error) {
	return c.Cluster.boundaryGhostRegions(ctx, world, space, c.instance)
}

func (c *Cluster) boundaryGhostRegions(ctx context.Context, world foundation.WorldID, space foundation.SpaceID, instance string) (v1.BoundaryGhostRegions, error) {
	roster, err := c.tileRoster(ctx, instance)
	if err != nil {
		return v1.BoundaryGhostRegions{}, err
	}
	if world != roster[0].WorldID || space != roster[0].Spaces[0].ID {
		return v1.BoundaryGhostRegions{}, v1.ErrNotFound
	}
	advertises := func(cap v1.Capabilities) bool { return slices.Contains(cap.Queries, v1.BoundaryGhostRegionsQuery) }
	if !slices.ContainsFunc(roster, advertises) {
		return v1.BoundaryGhostRegions{}, v1.ErrUnsupported
	}
	pages, err := gather(ctx, c.sources, func(i int, source v1.Backend) (v1.BoundaryGhostRegions, error) {
		if !advertises(roster[i]) {
			return v1.BoundaryGhostRegions{}, v1.ErrUnsupported
		}
		if client, ok := source.(*v1.Client); ok {
			source = client.WithInstance(roster[i].InstanceID)
		}
		reader, ok := source.(v1.BoundaryGhostRegionReader)
		if !ok {
			return v1.BoundaryGhostRegions{}, v1.ErrUnsupported
		}
		page, err := reader.BoundaryGhostRegions(ctx, world, space)
		if err == nil && (len(page.Sources) != 1 || page.InstanceID != roster[i].InstanceID ||
			page.WorldID != world || page.SpaceID != space || page.Sources[0].WorkerID != roster[i].WorkerID ||
			len(page.Regions) > v1.MaxBoundaryGhostRegions) {
			return v1.BoundaryGhostRegions{}, v1.ErrUnavailable
		}
		return page, err
	})
	if err != nil {
		return v1.BoundaryGhostRegions{}, err
	}
	out := v1.BoundaryGhostRegions{InstanceID: clusterID(roster), WorldID: world, SpaceID: space,
		Sources: make([]v1.BoundaryGhostSource, 0, len(pages)), Regions: []v1.BoundaryGhostRegion{}}
	for i, page := range pages {
		if errors.Is(page.err, v1.ErrForbidden) {
			return v1.BoundaryGhostRegions{}, page.err
		}
		if page.err == nil {
			out.Sources = append(out.Sources, page.value.Sources[0])
			out.Regions = append(out.Regions, page.value.Regions...)
			continue
		}
		status := "unavailable"
		if !advertises(roster[i]) {
			status = "unsupported"
		}
		out.Sources = append(out.Sources, v1.BoundaryGhostSource{WorkerID: roster[i].WorkerID, InstanceID: roster[i].InstanceID, Status: status})
	}
	return out, nil
}
