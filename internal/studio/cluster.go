package studio

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"
	"sync"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

const MaxWorkerSources = 8

// Cluster combines a fixed roster of separately configured Worker endpoints.
// Per-Worker captures have independent publication timelines.
type Cluster struct {
	sources         []v1.Backend
	requiredStorage uint64
	mu              sync.Mutex
	cached          []v1.Capabilities
	until           time.Time
	tileMu          sync.Mutex
	committedSample committedTileSource
}

func NewCluster(sources []v1.Backend) (*Cluster, error) {
	if len(sources) < 2 || len(sources) > MaxWorkerSources {
		return nil, v1.ErrBadQuery
	}
	return &Cluster{sources: slices.Clone(sources)}, nil
}

type outcome[T any] struct {
	index int
	value T
	err   error
}

func gather[T any](ctx context.Context, roster []v1.Backend, request func(int, v1.Backend) (T, error)) ([]outcome[T], error) {
	results := make(chan outcome[T], len(roster))
	for i, source := range roster {
		go func() {
			value, err := request(i, source)
			results <- outcome[T]{i, value, err}
		}()
	}
	out := make([]outcome[T], len(roster))
	for range roster {
		select {
		case item := <-results:
			out[item.index] = item
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return out, nil
}

func (c *Cluster) roster(ctx context.Context) ([]v1.Capabilities, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if time.Now().Before(c.until) {
		return c.cached, nil
	}
	discovered, err := gather(ctx, c.sources, func(_ int, backend v1.Backend) (v1.Capabilities, error) {
		caps, err := backend.Capabilities(ctx)
		if err != nil || c.requiredStorage == 0 {
			return caps, err
		}
		client, ok := backend.(*v1.Client)
		if !ok || caps.Mode != "durable-mesh" || caps.WorkerID == "" || len(caps.Spaces) != 1 ||
			!slices.Contains(caps.Queries, "storage-status") {
			return v1.Capabilities{}, v1.ErrUnsupported
		}
		report, err := client.WithInstance(caps.InstanceID).Storage(ctx, caps.WorldID, caps.Spaces[0].ID)
		if err != nil {
			return v1.Capabilities{}, err
		}
		if report.Divergent || report.WorkerID != caps.WorkerID || report.InstanceID != caps.InstanceID {
			return v1.Capabilities{}, v1.ErrUnavailable
		}
		matched := false
		for _, endpoint := range report.Endpoints {
			if endpoint.Connection != "responding" {
				continue
			}
			if endpoint.ClusterID != c.requiredStorage {
				return v1.Capabilities{}, v1.ErrUnavailable
			}
			matched = true
		}
		if !matched {
			return v1.Capabilities{}, v1.ErrUnavailable
		}
		return caps, nil
	})
	if err != nil {
		return nil, err
	}
	workers := make(map[foundation.NodeID]bool, len(discovered))
	caps := make([]v1.Capabilities, len(discovered))
	for i, item := range discovered {
		if item.err != nil {
			return nil, item.err
		}
		cap := item.value
		if len(cap.Spaces) != 1 || cap.WorkerID == "" || workers[cap.WorkerID] {
			return nil, v1.ErrUnsupported
		}
		if i > 0 {
			if caps[0].WorldID != cap.WorldID || caps[0].Mode != cap.Mode || caps[0].Spaces[0].ID != cap.Spaces[0].ID {
				return nil, v1.ErrUnsupported
			}
			if !matchingTopology(caps[0].Spaces[0], cap.Spaces[0]) {
				return nil, v1.ErrUnavailable
			}
		}
		workers[cap.WorkerID] = true
		caps[i] = cap
	}
	c.cached, c.until = caps, time.Now().Add(time.Second)
	return caps, nil
}

func matchingTopology(x, y v1.Space) bool {
	return x.Bounds == y.Bounds && x.ChunkSize == y.ChunkSize && x.TopologyVersion == y.TopologyVersion &&
		slices.Equal(x.Cells, y.Cells)
}

func clusterID(roster []v1.Capabilities) string {
	hash := sha256.New()
	for _, cap := range roster {
		hash.Write([]byte(cap.InstanceID))
		hash.Write([]byte{0})
	}
	return hex.EncodeToString(hash.Sum(nil)[:16])
}

func (c *Cluster) Capabilities(ctx context.Context) (v1.Capabilities, error) {
	roster, err := c.roster(ctx)
	if err != nil {
		return v1.Capabilities{}, err
	}
	return clusterCapabilities(roster), nil
}

func clusterCapabilities(roster []v1.Capabilities) v1.Capabilities {
	out := roster[0]
	out.Spaces = slices.Clone(out.Spaces)
	out.Spaces[0].Cadence = "per Worker"
	out.Spaces[0].ChunkPopulation = false
	out.WorkerID, out.InstanceID = "", clusterID(roster)
	out.EventSources = nil
	out.EventTypes = v1.ObservedEventTypes()
	out.Queries = slices.DeleteFunc(slices.Clone(out.Queries), func(q string) bool {
		return q == "native-events" || q == "trace-query" || q == v1.ClusterTopologyQuery || q == "storage-status" ||
			q == "worker-rpc-observations" || q == v1.WorldOverviewQuery || q == v1.ChunkPopulationQuery || q == v1.WorkerSpatialTilesQuery || q == v1.SpatialTilesQuery || q == v1.CommittedSpatialTilesQuery || q == v1.AuthoritySpatialTilesQuery || q == v1.SpatialAuthorityCountsQuery || q == v1.SpatialRegionAuthorityCountsQuery || q == v1.SpatialRegionTimerCountsQuery || q == v1.CommittedSpatialTileMoversQuery || q == v1.CommittedSpatialTilePlanMoversQuery || q == v1.SpatialCellCountsQuery || q == v1.PositionedTimerPopulationQuery || q == v1.SpatialTileStreamQuery || q == v1.WideViewportQuery || q == v1.BoundaryGhostQuery || q == v1.BoundaryGhostRegionsQuery || q == v1.TimerEventQuery || q == v1.OperationReceiptQuery || q == v1.OperationEventQuery
	})
	for _, cap := range roster {
		if !slices.Contains(cap.EventSources, cap.WorkerID) {
			continue
		}
		out.EventSources = append(out.EventSources, cap.WorkerID)
		for _, kind := range cap.EventTypes {
			if !slices.Contains(out.EventTypes, kind) {
				out.EventTypes = append(out.EventTypes, kind)
			}
		}
	}
	if len(out.EventSources) > 0 {
		out.Queries = append(out.Queries, "native-events")
	}
	for _, capability := range []string{v1.OperationReceiptQuery, v1.OperationEventQuery, v1.TimerEventQuery, v1.BoundaryGhostQuery, v1.BoundaryGhostRegionsQuery} {
		if slices.ContainsFunc(roster, func(c v1.Capabilities) bool { return slices.Contains(c.Queries, capability) }) {
			out.Queries = append(out.Queries, capability)
		}
	}
	if slices.ContainsFunc(roster, func(c v1.Capabilities) bool { return slices.Contains(c.Queries, "trace-query") }) {
		out.Queries = append(out.Queries, "trace-query")
	}
	if !slices.ContainsFunc(roster, func(c v1.Capabilities) bool { return !slices.Contains(c.Queries, v1.WideViewportQuery) }) {
		out.Queries = append(out.Queries, v1.WideViewportQuery)
	}
	if slices.ContainsFunc(roster, func(c v1.Capabilities) bool { return slices.Contains(c.Queries, v1.ClusterTopologyQuery) }) {
		out.Queries = append(out.Queries, v1.ClusterTopologyQuery)
	}
	if slices.ContainsFunc(roster, func(c v1.Capabilities) bool { return slices.Contains(c.Queries, "worker-rpc-observations") }) {
		out.Queries = append(out.Queries, "worker-rpc-observations")
	}
	if slices.ContainsFunc(roster, func(c v1.Capabilities) bool { return slices.Contains(c.Queries, "storage-status") }) {
		out.Queries = append(out.Queries, "storage-status")
	}
	depth := roster[0].Spaces[0].SpatialTileDepth
	for _, cap := range roster {
		if !slices.Contains(cap.Queries, v1.WorkerSpatialTilesQuery) {
			depth = 0
			break
		}
		depth = min(depth, cap.Spaces[0].SpatialTileDepth)
	}
	out.Spaces[0].SpatialTileDepth = depth
	if depth != 0 {
		out.Queries = append(out.Queries, v1.WorkerSpatialTilesQuery)
		if out.Mode == "mesh" {
			out.Queries = append(out.Queries, v1.SpatialTilesQuery)
		}
	}
	if tileDepth := committedTileDepth(roster); out.Mode == "durable-mesh" && tileDepth > 0 {
		out.Queries = append(out.Queries, v1.CommittedSpatialTilesQuery)
		space := &out.Spaces[0]
		if v1.SupportsCommittedChunkPopulation(space.Bounds, space.ChunkSize, tileDepth) {
			space.ChunkPopulation = true
			out.Queries = append(out.Queries, v1.ChunkPopulationQuery)
		}
		if slices.ContainsFunc(roster, func(cap v1.Capabilities) bool {
			return supportsCommittedTiles(cap) && slices.Contains(cap.Queries, v1.AuthoritySpatialTilesQuery)
		}) {
			out.Queries = append(out.Queries, v1.AuthoritySpatialTilesQuery)
		}
		if slices.ContainsFunc(roster, func(cap v1.Capabilities) bool {
			return supportsCommittedTiles(cap) && slices.Contains(cap.Queries, v1.SpatialAuthorityCountsQuery)
		}) {
			out.Queries = append(out.Queries, v1.SpatialAuthorityCountsQuery)
		}
		if slices.ContainsFunc(roster, func(cap v1.Capabilities) bool {
			return supportsCommittedTiles(cap) && slices.Contains(cap.Queries, v1.SpatialRegionAuthorityCountsQuery)
		}) {
			out.Queries = append(out.Queries, v1.SpatialRegionAuthorityCountsQuery)
		}
		if slices.ContainsFunc(roster, func(cap v1.Capabilities) bool {
			return supportsCommittedTiles(cap) && slices.Contains(cap.Queries, v1.SpatialRegionTimerCountsQuery)
		}) {
			out.Queries = append(out.Queries, v1.SpatialRegionTimerCountsQuery)
		}
		if slices.ContainsFunc(roster, func(cap v1.Capabilities) bool {
			return supportsCommittedTiles(cap) && slices.Contains(cap.Queries, v1.CommittedSpatialTileMoversQuery)
		}) {
			out.Queries = append(out.Queries, v1.CommittedSpatialTileMoversQuery)
		}
		if slices.ContainsFunc(roster, func(cap v1.Capabilities) bool {
			return supportsCommittedTiles(cap) && slices.Contains(cap.Queries, v1.CommittedSpatialTilePlanMoversQuery)
		}) {
			out.Queries = append(out.Queries, v1.CommittedSpatialTilePlanMoversQuery)
		}
		if slices.ContainsFunc(roster, func(cap v1.Capabilities) bool {
			return supportsCommittedTiles(cap) && slices.Contains(cap.Queries, v1.SpatialCellCountsQuery)
		}) {
			out.Queries = append(out.Queries, v1.SpatialCellCountsQuery)
		}
		if slices.ContainsFunc(roster, func(cap v1.Capabilities) bool {
			return supportsCommittedTiles(cap) && slices.Contains(cap.Queries, v1.SpatialCellCountsQuery) &&
				slices.Contains(cap.Queries, v1.PositionedTimerPopulationQuery)
		}) {
			out.Queries = append(out.Queries, v1.PositionedTimerPopulationQuery)
		}
		if policy := committedTileKindPolicy(roster); len(policy) > 0 {
			out.Queries = append(out.Queries, v1.CommittedSpatialTileKindCountsQuery)
			if slices.ContainsFunc(roster, func(cap v1.Capabilities) bool {
				return supportsCommittedTiles(cap) && slices.Contains(cap.Queries, v1.CommittedSpatialTileKindsQuery) &&
					slices.Equal(policy, cap.Spaces[0].CommittedSpatialTileKinds)
			}) {
				out.Queries = append(out.Queries, v1.CommittedSpatialTileKindsQuery)
			}
			out.Spaces[0].CommittedSpatialTileKinds = slices.Clone(policy)
		}
		out.Spaces[0].SpatialTileDepth = tileDepth
	}
	if slices.Contains(out.Queries, v1.SpatialTilesQuery) || slices.Contains(out.Queries, v1.CommittedSpatialTilesQuery) {
		out.Queries = append(out.Queries, v1.WorldOverviewQuery)
	}
	out.Limits = append(slices.Clone(out.Limits),
		"Cluster observations combine separately timed Worker publications. Only configured sources are included.")
	return out
}

// Events reads one source so consumers can maintain independent resume cursors.
func (c *Cluster) Events(ctx context.Context, query v1.EventQuery) (v1.EventPage, error) {
	roster, err := c.roster(ctx)
	if err != nil {
		return v1.EventPage{}, err
	}
	return c.events(ctx, roster, query)
}

func (c *Cluster) events(ctx context.Context, roster []v1.Capabilities, query v1.EventQuery) (v1.EventPage, error) {
	if query.Worker == "" {
		return v1.EventPage{}, v1.ErrBadQuery
	}
	for i, cap := range roster {
		if query.Worker != cap.WorkerID || query.World != cap.WorldID || query.Space != cap.Spaces[0].ID {
			continue
		}
		source, ok := c.sources[i].(v1.EventReader)
		if !ok || !slices.Contains(cap.EventSources, cap.WorkerID) {
			return v1.EventPage{}, v1.ErrUnsupported
		}
		if query.TimerID != "" && !slices.Contains(cap.Queries, v1.TimerEventQuery) ||
			query.OperationID != "" && !slices.Contains(cap.Queries, v1.OperationEventQuery) {
			return v1.EventPage{}, v1.ErrUnsupported
		}
		if client, ok := source.(*v1.Client); ok {
			source = client.WithInstance(cap.InstanceID)
		}
		page, err := source.Events(ctx, query)
		if err != nil {
			return v1.EventPage{}, err
		}
		if page.SourceID != string(cap.WorkerID) || page.Next.Generation != cap.InstanceID {
			return v1.EventPage{}, v1.ErrNotFound
		}
		return page, nil
	}
	return v1.EventPage{}, v1.ErrNotFound
}

type productionClusterScope struct {
	*Cluster
	instance string
}

func (c productionClusterScope) Snapshot(ctx context.Context, query v1.Query) (v1.Snapshot, error) {
	return c.snapshot(ctx, query, c.instance, false)
}

func (c productionClusterScope) WideViewport(ctx context.Context, query v1.Query) (v1.Snapshot, error) {
	return c.snapshot(ctx, query, c.instance, true)
}

func (c productionClusterScope) Entity(ctx context.Context, world foundation.WorldID, space foundation.SpaceID, id foundation.EntityID) (v1.Detail, error) {
	return c.entity(ctx, world, space, id, c.instance)
}

func (c productionClusterScope) Diagnostics(ctx context.Context, world foundation.WorldID, space foundation.SpaceID) ([]v1.Metric, error) {
	return c.diagnostics(ctx, world, space, c.instance)
}

func (c *Cluster) source(i int, roster []v1.Capabilities) v1.Backend {
	backend := c.sources[i]
	if client, ok := backend.(*v1.Client); ok && c.requiredStorage != 0 {
		return client.WithInstance(roster[i].InstanceID)
	}
	return backend
}

func (c *Cluster) Snapshot(ctx context.Context, q v1.Query) (v1.Snapshot, error) {
	return c.snapshot(ctx, q, "", false)
}

func (c *Cluster) WideViewport(ctx context.Context, q v1.Query) (v1.Snapshot, error) {
	return c.snapshot(ctx, q, "", true)
}

func (c *Cluster) snapshot(ctx context.Context, q v1.Query, instance string, wide bool) (v1.Snapshot, error) {
	maxItems := v1.MaxPage
	if wide {
		maxItems = v1.MaxWideViewport
	}
	if q.Limit <= 0 || q.Limit > maxItems || wide && q.After != 0 {
		return v1.Snapshot{}, v1.ErrBadQuery
	}
	roster, err := c.roster(ctx)
	if err != nil {
		return v1.Snapshot{}, err
	}
	if instance != "" && clusterID(roster) != instance {
		return v1.Snapshot{}, v1.ErrNotFound
	}
	if q.World != roster[0].WorldID || q.Space != roster[0].Spaces[0].ID {
		return v1.Snapshot{}, v1.ErrNotFound
	}
	result, err := gather(ctx, c.sources, func(i int, _ v1.Backend) (v1.Snapshot, error) {
		if q.Worker != "" && q.Worker != roster[i].WorkerID {
			return v1.Snapshot{}, nil
		}
		source := c.source(i, roster)
		if !wide {
			return source.Snapshot(ctx, q)
		}
		reader, ok := source.(v1.WideViewportInspector)
		if !ok || !slices.Contains(roster[i].Queries, v1.WideViewportQuery) {
			return v1.Snapshot{}, v1.ErrUnsupported
		}
		if client, ok := source.(*v1.Client); ok {
			reader = client.WithInstance(roster[i].InstanceID)
		}
		return reader.WideViewport(ctx, q)
	})
	if err != nil {
		return v1.Snapshot{}, err
	}
	entities := make(map[foundation.EntityID]v1.Entity)
	out := v1.Snapshot{InstanceID: clusterID(roster), WorldID: q.World, SpaceID: q.Space,
		TopologyVersion: roster[0].Spaces[0].TopologyVersion, Entities: []v1.Entity{}}
	matched := false
	var fence foundation.EntityID
	for i, item := range result {
		if item.err != nil {
			return v1.Snapshot{}, item.err
		}
		page := item.value
		if q.Worker != "" && q.Worker != roster[i].WorkerID {
			continue
		}
		matched = true
		if page.TopologyVersion != out.TopologyVersion || page.InstanceID != roster[i].InstanceID {
			return v1.Snapshot{}, v1.ErrUnavailable
		}
		if out.SampledAt.IsZero() || page.SampledAt.Before(out.SampledAt) {
			out.SampledAt = page.SampledAt
		}
		if page.Next != 0 && (fence == 0 || page.Next < fence) {
			fence = page.Next
		}
		for _, e := range page.Entities {
			previous, exists := entities[e.ID]
			if exists && e.Epoch == previous.Epoch && (e.AuthorityWorker != previous.AuthorityWorker || e.AuthorityCell != previous.AuthorityCell) {
				return v1.Snapshot{}, v1.ErrUnavailable
			}
			if !exists || e.Epoch > previous.Epoch || e.Epoch == previous.Epoch && e.ViewVersion > previous.ViewVersion {
				entities[e.ID] = e
			}
		}
		if q.Worker != "" {
			out.TotalEntities, out.CountScope = page.TotalEntities, page.CountScope
			out.ProjectionSequence = page.ProjectionSequence
		}
	}
	if !matched {
		return v1.Snapshot{}, v1.ErrUnsupported
	}
	for _, row := range entities {
		if fence == 0 || row.ID <= fence {
			out.Entities = append(out.Entities, row)
		}
	}
	slices.SortFunc(out.Entities, func(a, b v1.Entity) int { return cmp.Compare(a.ID, b.ID) })
	if len(out.Entities) > q.Limit {
		out.Entities = out.Entities[:q.Limit]
		fence = out.Entities[len(out.Entities)-1].ID
	}
	out.Next = fence
	return out, nil
}

func (c *Cluster) Entity(ctx context.Context, world foundation.WorldID, space foundation.SpaceID, id foundation.EntityID) (v1.Detail, error) {
	return c.entity(ctx, world, space, id, "")
}

func (c *Cluster) entity(ctx context.Context, world foundation.WorldID, space foundation.SpaceID, id foundation.EntityID, instance string) (v1.Detail, error) {
	roster, err := c.roster(ctx)
	if err != nil {
		return v1.Detail{}, err
	}
	if (instance != "" && clusterID(roster) != instance) || world != roster[0].WorldID || space != roster[0].Spaces[0].ID {
		return v1.Detail{}, v1.ErrNotFound
	}
	if roster[0].Mode == "durable-mesh" {
		// Durable exact reads use canonical shared storage, so query one
		// Worker with failover instead of multiplying the storage requests.
		for i := range c.sources {
			detail, err := c.source(i, roster).Entity(ctx, world, space, id)
			if !errors.Is(err, v1.ErrUnavailable) {
				return detail, err
			}
		}
		return v1.Detail{}, v1.ErrUnavailable
	}
	var diagnostic error
	for _, source := range c.sources {
		detail, err := source.Entity(ctx, world, space, id)
		if err == nil {
			return detail, nil
		}
		if !errors.Is(err, v1.ErrNotFound) {
			diagnostic = err
		}
	}
	if diagnostic != nil {
		return v1.Detail{}, diagnostic
	}
	return v1.Detail{}, v1.ErrNotFound
}

func (c *Cluster) Diagnostics(ctx context.Context, world foundation.WorldID, space foundation.SpaceID) ([]v1.Metric, error) {
	return c.diagnostics(ctx, world, space, "")
}

func (c *Cluster) diagnostics(ctx context.Context, world foundation.WorldID, space foundation.SpaceID, instance string) ([]v1.Metric, error) {
	var roster []v1.Capabilities
	if c.requiredStorage != 0 {
		current, err := c.roster(ctx)
		if err != nil {
			return nil, err
		}
		if (instance != "" && clusterID(current) != instance) || world != current[0].WorldID || space != current[0].Spaces[0].ID {
			return nil, v1.ErrNotFound
		}
		roster = current
	}
	result, err := gather(ctx, c.sources, func(i int, _ v1.Backend) ([]v1.Metric, error) {
		return c.source(i, roster).Diagnostics(ctx, world, space)
	})
	if err != nil {
		return nil, err
	}
	all := []v1.Metric{}
	for _, item := range result {
		if item.err != nil {
			return nil, item.err
		}
		all = append(all, item.value...)
	}
	return all, nil
}

func (c *Cluster) Receipt(ctx context.Context, world foundation.WorldID, space foundation.SpaceID,
	id foundation.EntityID, command string,
) (v1.Receipt, error) {
	return c.receipt(ctx, world, space, id, "", command, "")
}

func (c *Cluster) OperationReceipt(ctx context.Context, world foundation.WorldID, space foundation.SpaceID,
	id foundation.EntityID, operation v1.ReceiptOperation, key string,
) (v1.Receipt, error) {
	return c.receipt(ctx, world, space, id, operation, key, "")
}

func (c productionClusterScope) Receipt(ctx context.Context, world foundation.WorldID, space foundation.SpaceID,
	id foundation.EntityID, command string,
) (v1.Receipt, error) {
	return c.Cluster.receipt(ctx, world, space, id, "", command, c.instance)
}

func (c productionClusterScope) OperationReceipt(ctx context.Context, world foundation.WorldID, space foundation.SpaceID,
	id foundation.EntityID, operation v1.ReceiptOperation, key string,
) (v1.Receipt, error) {
	return c.Cluster.receipt(ctx, world, space, id, operation, key, c.instance)
}

func (c *Cluster) receipt(ctx context.Context, world foundation.WorldID, space foundation.SpaceID,
	id foundation.EntityID, operation v1.ReceiptOperation, key, instance string,
) (v1.Receipt, error) {
	if !operation.Valid() {
		return v1.Receipt{}, v1.ErrBadQuery
	}
	roster, err := c.roster(ctx)
	if err != nil {
		return v1.Receipt{}, err
	}
	caps := clusterCapabilities(roster)
	if caps.WorldID != world || caps.Spaces[0].ID != space || instance != "" && caps.InstanceID != instance {
		return v1.Receipt{}, v1.ErrNotFound
	}
	capability := "command-receipt"
	if operation != "" {
		capability = v1.OperationReceiptQuery
	}
	if !slices.Contains(caps.Queries, capability) {
		return v1.Receipt{}, v1.ErrUnsupported
	}
	for i, worker := range roster {
		if !slices.Contains(worker.Queries, capability) {
			continue
		}
		var result v1.Receipt
		var err error
		source := c.source(i, roster)
		if operation == "" {
			reader, ok := source.(v1.ReceiptInspector)
			if !ok {
				continue
			}
			result, err = reader.Receipt(ctx, world, space, id, key)
		} else {
			reader, ok := source.(v1.OperationReceiptInspector)
			if !ok {
				continue
			}
			result, err = reader.OperationReceipt(ctx, world, space, id, operation, key)
		}
		if !errors.Is(err, v1.ErrUnavailable) {
			return result, err
		}
	}
	return v1.Receipt{}, v1.ErrUnavailable
}
