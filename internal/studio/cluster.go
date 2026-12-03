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
	sources []v1.Backend
	mu      sync.Mutex
	cached  []v1.Capabilities
	until   time.Time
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
		return backend.Capabilities(ctx)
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
	out := roster[0]
	out.Spaces = slices.Clone(out.Spaces)
	out.Spaces[0].Cadence = "per Worker"
	out.WorkerID, out.InstanceID = "", clusterID(roster)
	out.Limits = append(slices.Clone(out.Limits),
		"Cluster observations combine separately timed Worker publications. Only configured sources are included.")
	return out, nil
}

func (c *Cluster) Snapshot(ctx context.Context, q v1.Query) (v1.Snapshot, error) {
	if q.Limit <= 0 || q.Limit > v1.MaxPage {
		return v1.Snapshot{}, v1.ErrBadQuery
	}
	roster, err := c.roster(ctx)
	if err != nil {
		return v1.Snapshot{}, err
	}
	if q.World != roster[0].WorldID || q.Space != roster[0].Spaces[0].ID {
		return v1.Snapshot{}, v1.ErrNotFound
	}
	result, err := gather(ctx, c.sources, func(i int, backend v1.Backend) (v1.Snapshot, error) {
		if q.Worker != "" && q.Worker != roster[i].WorkerID {
			return v1.Snapshot{}, nil
		}
		return backend.Snapshot(ctx, q)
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
	roster, err := c.roster(ctx)
	if err != nil {
		return v1.Detail{}, err
	}
	if world != roster[0].WorldID || space != roster[0].Spaces[0].ID {
		return v1.Detail{}, v1.ErrNotFound
	}
	if roster[0].Mode == "durable-mesh" {
		// Durable exact reads use canonical shared storage, so query one
		// Worker with failover instead of multiplying the storage requests.
		for _, source := range c.sources {
			detail, err := source.Entity(ctx, world, space, id)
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
	result, err := gather(ctx, c.sources, func(_ int, backend v1.Backend) ([]v1.Metric, error) {
		return backend.Diagnostics(ctx, world, space)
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
	caps, err := c.Capabilities(ctx)
	if err != nil {
		return v1.Receipt{}, err
	}
	if caps.WorldID != world || caps.Spaces[0].ID != space {
		return v1.Receipt{}, v1.ErrNotFound
	}
	if !slices.Contains(caps.Queries, "command-receipt") {
		return v1.Receipt{}, v1.ErrUnsupported
	}
	for _, source := range c.sources {
		reader, ok := source.(v1.ReceiptInspector)
		if !ok {
			continue
		}
		r, err := reader.Receipt(ctx, world, space, id, command)
		if !errors.Is(err, v1.ErrUnavailable) {
			return r, err
		}
	}
	return v1.Receipt{}, v1.ErrUnavailable
}
