package v1

import (
	"encoding/binary"
	"hash/fnv"
	"math"
	"slices"

	"distributed_world_engine/engine/foundation"
)

// MergeFixedWorkerTiles combines sampled publications from a verified
// fixed-ownership roster. Its callers must establish that the Workers cannot
// concurrently publish an entity under different owners, and authenticate the
// supplied source incarnations. Missing publications remain explicit.
func MergeFixedWorkerTiles(q TileQuery, instance string, space Space, pages []SpatialTilePage) (SpatialTilePage, error) {
	if err := q.Validate(); err != nil {
		return SpatialTilePage{}, err
	}
	if q.Worker != "" || space.ID != q.Space {
		return SpatialTilePage{}, ErrBadQuery
	}
	if len(space.Cells) > 512 || len(pages) > 512 {
		return SpatialTilePage{}, ErrBudget
	}
	active := make(map[foundation.NodeID]bool, len(space.Cells))
	for _, cell := range space.Cells {
		if cell.Worker == "" {
			return SpatialTilePage{}, ErrUnavailable
		}
		active[cell.Worker] = true
	}

	out := SpatialTilePage{InstanceID: instance, WorldID: q.World, SpaceID: q.Space, Level: q.Level,
		WorldBounds: space.Bounds, TopologyVersion: space.TopologyVersion, Coverage: TileCoverageComplete,
		Consistency: TileConsistencyFixedOwnership}
	revision := fnv.New64a()
	var counter [8]byte
	for _, page := range pages {
		if len(page.Sources) != 1 || page.Consistency != TileConsistencyPublication ||
			page.TopologyVersion != space.TopologyVersion || page.WorldBounds != space.Bounds {
			return SpatialTilePage{}, ErrUnavailable
		}
		source := page.Sources[0]
		query := q
		query.Worker = source.WorkerID
		if !active[query.Worker] || !page.Matches(query, source.InstanceID) {
			return SpatialTilePage{}, ErrUnavailable
		}
		if len(out.Sources) == 0 {
			out.Tiles = make([]SpatialTile, len(page.Tiles))
			for i, tile := range page.Tiles {
				out.Tiles[i] = SpatialTile{X: tile.X, Y: tile.Y, Bounds: tile.Bounds}
			}
		}
		if page.ProjectedCount > math.MaxUint64-out.LogicalCount {
			return SpatialTilePage{}, ErrBudget
		}
		for i, tile := range page.Tiles {
			if tile.Bounds != out.Tiles[i].Bounds {
				return SpatialTilePage{}, ErrUnavailable
			}
			out.Tiles[i].LogicalCount += tile.ProjectedCount
		}
		if out.SampledAt.IsZero() || page.SampledAt.Before(out.SampledAt) {
			out.SampledAt = page.SampledAt
		}
		out.LogicalCount += page.ProjectedCount
		out.Sources = append(out.Sources, source)
		revision.Write([]byte(source.InstanceID))
		revision.Write([]byte{0})
		binary.BigEndian.PutUint64(counter[:], source.Revision)
		revision.Write(counter[:])
		active[source.WorkerID] = false
	}
	if len(out.Sources) == 0 {
		return SpatialTilePage{}, ErrUnavailable
	}
	out.Revision = max(1, revision.Sum64())
	for worker, missing := range active {
		if missing {
			out.MissingWorkers = append(out.MissingWorkers, worker)
		}
	}
	if len(out.MissingWorkers) != 0 {
		out.Coverage = TileCoveragePartial
		slices.Sort(out.MissingWorkers)
	}
	if !out.Matches(q, instance) {
		return SpatialTilePage{}, ErrUnavailable
	}
	return out, nil
}
