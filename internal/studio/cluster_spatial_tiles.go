package studio

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

func (s *Server) selectedSpatialTiles(r *http.Request) (v1.Backend, error) {
	_, upstream := s.active()
	if cluster, ok := upstream.(*Cluster); ok {
		instances := r.URL.Query()["instance"]
		if len(instances) != 1 || instances[0] == "" || len(instances[0]) > 128 {
			return nil, v1.ErrBadQuery
		}
		return productionClusterScope{Cluster: cluster, instance: instances[0]}, nil
	}
	source, err := s.selected(r)
	if client, ok := source.(*v1.Client); ok && err == nil {
		source = client.WithInstance(r.URL.Query().Get("instance"))
	}
	return source, err
}

func (c *Cluster) SpatialTiles(ctx context.Context, query v1.TileQuery) (v1.SpatialTilePage, error) {
	return c.spatialTiles(ctx, query, "")
}

func (c productionClusterScope) SpatialTiles(ctx context.Context, query v1.TileQuery) (v1.SpatialTilePage, error) {
	return c.spatialTiles(ctx, query, c.instance)
}

func (c *Cluster) tileRoster(ctx context.Context, instance string) ([]v1.Capabilities, error) {
	discovery, cancel := context.WithTimeout(ctx, 600*time.Millisecond)
	defer cancel()
	roster, err := c.roster(discovery)
	if err == nil {
		if instance != "" && clusterID(roster) != instance {
			return nil, v1.ErrNotFound
		}
		return roster, nil
	}
	// The verified roster pins each endpoint's incarnation across a
	// transient outage. Durable aggregates come from the selected
	// authority-store materialization, independently of peer projections.
	if ctx.Err() != nil || instance == "" || errors.Is(err, v1.ErrForbidden) || errors.Is(err, v1.ErrUnsupported) {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.cached) > 0 && (c.cached[0].Mode == "mesh" || committedTileDepth(c.cached) > 0) &&
		clusterID(c.cached) == instance {
		return c.cached, nil
	}
	return nil, err
}

func (c *Cluster) spatialTiles(ctx context.Context, q v1.TileQuery, instance string) (v1.SpatialTilePage, error) {
	if err := q.Validate(); err != nil {
		return v1.SpatialTilePage{}, err
	}
	if !q.Committed && (q.Kind != "" || q.GroupKind) {
		return v1.SpatialTilePage{}, v1.ErrUnsupported
	}
	roster, err := c.tileRoster(ctx, instance)
	if err != nil {
		return v1.SpatialTilePage{}, err
	}
	space := roster[0].Spaces[0]
	if q.World != roster[0].WorldID || q.Space != space.ID {
		return v1.SpatialTilePage{}, v1.ErrNotFound
	}
	if q.Population != "" && (!q.Committed || roster[0].Mode != "durable-mesh") {
		return v1.SpatialTilePage{}, v1.ErrUnsupported
	}
	clusterInstance := clusterID(roster)
	if q.Worker != "" {
		for i, cap := range roster {
			if cap.WorkerID == q.Worker {
				page, err := c.workerSpatialTiles(ctx, q, roster, i)
				page.InstanceID = clusterInstance
				return page, err
			}
		}
		return v1.SpatialTilePage{}, v1.ErrNotFound
	}
	if roster[0].Mode == "durable-mesh" {
		q.Committed = true
		page, err := c.committedSpatialTiles(ctx, q, roster)
		page.InstanceID = clusterInstance
		return page, err
	}
	if roster[0].Mode != "mesh" || q.Committed {
		return v1.SpatialTilePage{}, v1.ErrUnsupported
	}
	if len(space.Cells) > 512 {
		return v1.SpatialTilePage{}, v1.ErrBudget
	}
	active := make(map[foundation.NodeID]bool, len(space.Cells))
	for _, cell := range space.Cells {
		if cell.Worker == "" {
			return v1.SpatialTilePage{}, v1.ErrUnavailable
		}
		active[cell.Worker] = true
	}
	results, err := gather(ctx, c.sources, func(i int, _ v1.Backend) (v1.SpatialTilePage, error) {
		worker := roster[i].WorkerID
		if !active[worker] {
			return v1.SpatialTilePage{}, v1.ErrNotFound
		}
		query := q
		query.Worker = worker
		return c.workerSpatialTiles(ctx, query, roster, i)
	})
	if err != nil {
		return v1.SpatialTilePage{}, err
	}
	pages := make([]v1.SpatialTilePage, 0, len(results))
	for _, sample := range results {
		if errors.Is(sample.err, v1.ErrForbidden) || errors.Is(sample.err, v1.ErrBudget) {
			return v1.SpatialTilePage{}, sample.err
		}
		if sample.err == nil {
			pages = append(pages, sample.value)
		}
	}
	return v1.MergeFixedWorkerTiles(q, clusterInstance, space, pages)
}

type committedTileSource struct {
	worker   foundation.NodeID
	cluster  uint64
	revision uint64
}

func supportsCommittedTiles(cap v1.Capabilities) bool {
	return cap.Mode == "durable-mesh" && slices.Contains(cap.Queries, v1.CommittedSpatialTilesQuery) &&
		cap.Spaces[0].SpatialTileDepth > 0
}

func committedTileDepth(roster []v1.Capabilities) uint8 {
	var depth uint8
	for _, cap := range roster {
		if supportsCommittedTiles(cap) && (depth == 0 || cap.Spaces[0].SpatialTileDepth < depth) {
			depth = cap.Spaces[0].SpatialTileDepth
		}
	}
	return depth
}

// Providers must report a consistent configured kind policy before combining
// or failing over classified reads within one cluster scope.
func committedTileKindPolicy(roster []v1.Capabilities) []string {
	var policy []string
	for _, cap := range roster {
		if !supportsCommittedTiles(cap) || !slices.Contains(cap.Queries, v1.CommittedSpatialTileKindCountsQuery) {
			continue
		}
		kinds := cap.Spaces[0].CommittedSpatialTileKinds
		if len(kinds) == 0 || policy != nil && !slices.Equal(policy, kinds) {
			return nil
		}
		policy = kinds
	}
	return policy
}

func (c *Cluster) committedSpatialTiles(ctx context.Context, q v1.TileQuery, roster []v1.Capabilities) (v1.SpatialTilePage, error) {
	depth := committedTileDepth(roster)
	if depth == 0 || q.Level > depth {
		return v1.SpatialTilePage{}, v1.ErrUnsupported
	}
	kinds := committedTileKindPolicy(roster)
	if q.GroupKind && len(kinds) == 0 || q.Kind != "" && !slices.Contains(kinds, q.Kind) {
		return v1.SpatialTilePage{}, v1.ErrUnsupported
	}
	c.tileMu.Lock()
	previous := c.committedSample
	c.tileMu.Unlock()
	supportsFilter := func(cap v1.Capabilities) bool {
		return supportsCommittedTiles(cap) && (q.AuthorityNode == "" || slices.Contains(cap.Queries, v1.AuthoritySpatialTilesQuery)) &&
			(!q.GroupAuthority || slices.Contains(cap.Queries, v1.SpatialAuthorityCountsQuery)) &&
			(!q.RegionalAuthority || slices.Contains(cap.Queries, v1.SpatialRegionAuthorityCountsQuery)) &&
			(!q.GroupTimers || slices.Contains(cap.Queries, v1.SpatialRegionTimerCountsQuery)) &&
			(q.Population != v1.TileCommittedMovers || slices.Contains(cap.Queries, v1.CommittedSpatialTileMoversQuery)) &&
			(q.Population != v1.TileCommittedPositionMovers || slices.Contains(cap.Queries, v1.CommittedSpatialTilePlanMoversQuery)) &&
			(!q.GroupCells || slices.Contains(cap.Queries, v1.SpatialCellCountsQuery)) &&
			(q.Kind == "" || slices.Contains(cap.Queries, v1.CommittedSpatialTileKindsQuery) && slices.Equal(kinds, cap.Spaces[0].CommittedSpatialTileKinds)) &&
			(!q.GroupKind || slices.Contains(cap.Queries, v1.CommittedSpatialTileKindCountsQuery) && slices.Equal(kinds, cap.Spaces[0].CommittedSpatialTileKinds))
	}
	preferred := slices.IndexFunc(roster, func(cap v1.Capabilities) bool {
		return cap.WorkerID == previous.worker && supportsFilter(cap)
	})
	if preferred < 0 {
		preferred = slices.IndexFunc(roster, supportsFilter)
	}
	if preferred < 0 {
		return v1.SpatialTilePage{}, v1.ErrUnsupported
	}
	lastErr := v1.ErrUnavailable
	for offset := range len(roster) {
		index := (preferred + offset) % len(roster)
		if !supportsFilter(roster[index]) {
			continue
		}
		// A development connection learns its storage lineage from the
		// first chosen provider. Production pins it when configured.
		if offset != 0 && previous.cluster == 0 && c.requiredStorage == 0 {
			break
		}
		if err := ctx.Err(); err != nil {
			return v1.SpatialTilePage{}, err
		}
		page, err := c.workerSpatialTiles(ctx, q, roster, index)
		if err == nil && q.GroupKind && (page.KindCounts == nil || !slices.EqualFunc(page.KindCounts.Kinds, kinds,
			func(count v1.SpatialTileKindCount, kind string) bool { return count.Kind == kind })) {
			err = v1.ErrUnavailable
		}
		switch {
		case errors.Is(err, v1.ErrForbidden), errors.Is(err, v1.ErrUnauthenticated), errors.Is(err, v1.ErrBadQuery), errors.Is(err, v1.ErrBudget):
			return v1.SpatialTilePage{}, err
		case err != nil:
			lastErr = err
		case c.acceptCommittedTileSource(page, roster[index].WorkerID):
			return page, nil
		default:
			lastErr = v1.ErrUnavailable
		}
	}
	return v1.SpatialTilePage{}, lastErr
}

func (c *Cluster) acceptCommittedTileSource(page v1.SpatialTilePage, worker foundation.NodeID) bool {
	c.tileMu.Lock()
	defer c.tileMu.Unlock()
	latest := c.committedSample
	if latest.cluster != 0 && (page.StorageCluster != latest.cluster || page.Revision < latest.revision) {
		return false
	}
	c.committedSample = committedTileSource{worker: worker, cluster: page.StorageCluster, revision: page.Revision}
	return true
}

func (c *Cluster) workerSpatialTiles(ctx context.Context, q v1.TileQuery, roster []v1.Capabilities, index int) (v1.SpatialTilePage, error) {
	cap := roster[index]
	space := cap.Spaces[0]
	capability, consistency := v1.WorkerSpatialTilesQuery, v1.TileConsistencyPublication
	if q.Committed {
		capability, consistency = v1.CommittedSpatialTilesQuery, v1.TileConsistencyCommitted
	}
	if !slices.Contains(cap.Queries, capability) || q.Level > space.SpatialTileDepth {
		return v1.SpatialTilePage{}, v1.ErrUnsupported
	}
	source := c.sources[index]
	if client, ok := source.(*v1.Client); ok {
		source = client.WithInstance(cap.InstanceID)
	}
	reader, ok := source.(v1.SpatialTileReader)
	if !ok {
		return v1.SpatialTilePage{}, v1.ErrUnsupported
	}
	read, cancel := context.WithTimeout(ctx, 800*time.Millisecond)
	defer cancel()
	page, err := reader.SpatialTiles(read, q)
	if err != nil {
		return v1.SpatialTilePage{}, err
	}
	if !page.Matches(q, cap.InstanceID) || page.Consistency != consistency ||
		page.TopologyVersion != space.TopologyVersion || page.WorldBounds != space.Bounds ||
		page.Sources[0].InstanceID != cap.InstanceID || page.Sources[0].WorkerID != cap.WorkerID ||
		q.Committed && c.requiredStorage != 0 && page.StorageCluster != c.requiredStorage {
		return v1.SpatialTilePage{}, v1.ErrUnavailable
	}
	return page, nil
}

// The tile stream has dedicated admission capacity. Diagnostic and camera
// reads can still proceed when all tile subscribers are active.
func (s *Server) spatialTileWatch() http.HandlerFunc {
	active := make(chan struct{}, 4)
	watch := v1.SpatialTileStreamHandler(func(r *http.Request, q v1.TileQuery) (v1.SpatialTilePage, error) {
		var page v1.SpatialTilePage
		err := s.productionSampling.read(r.Context(), func(ctx context.Context) error {
			// Re-resolve the scoped source on every sample. Switching a
			// sandbox or restarting a Worker fences its earlier stream.
			source, err := s.selectedSpatialTiles(r.WithContext(ctx))
			if err != nil {
				return err
			}
			reader, ok := source.(v1.SpatialTileReader)
			if !ok {
				return v1.ErrUnsupported
			}
			page, err = reader.SpatialTiles(ctx, q)
			if err != nil && errors.Is(ctx.Err(), context.Canceled) {
				s.telemetry.traffic.cancelledRead(trafficScope{instance: r.URL.Query().Get("instance"), world: q.World, space: q.Space}, true)
			}
			return err
		})
		return page, err
	})
	return func(w http.ResponseWriter, r *http.Request) {
		select {
		case active <- struct{}{}:
			defer func() { <-active }()
		default:
			v1.WriteError(w, v1.ErrUnavailable)
			return
		}
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		stop := context.AfterFunc(s.root, cancel)
		defer stop()
		query := r.URL.Query()
		world, space, err := v1.ParseScope(query)
		if err != nil {
			v1.WriteError(w, err)
			return
		}
		writer := &tileTrafficWriter{ResponseWriter: w, meter: &s.telemetry.traffic,
			scope: trafficScope{instance: query.Get("instance"), world: world, space: space}}
		defer func() { writer.meter.close(writer.scope, writer.stream) }()
		watch(writer, r.WithContext(ctx))
	}
}
