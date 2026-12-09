package v1

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"distributed_world_engine/engine/foundation"
)

const ChunkPopulationQuery = "chunk-population"
const ChunkPopulationPath = Prefix + "/spatial/chunks"

type ChunkPopulation struct {
	InstanceID      string             `json:"instanceId"`
	WorldID         foundation.WorldID `json:"worldId"`
	SpaceID         foundation.SpaceID `json:"spaceId"`
	X               int64              `json:"x,string"`
	Y               int64              `json:"y,string"`
	Bounds          foundation.Bounds  `json:"bounds"`
	TopologyVersion uint64             `json:"topologyVersion,string"`
	LogicalCount    uint64             `json:"logicalCount,string"`
	StorageCluster  uint64             `json:"storageCluster,string,omitempty"`
	StorageRevision uint64             `json:"storageRevision,string,omitempty"`
	SampledAt       time.Time          `json:"sampledAt"`
}

type ChunkPopulationReader interface {
	ChunkPopulation(context.Context, foundation.WorldID, foundation.SpaceID, foundation.GridCoord) (ChunkPopulation, error)
}

func ChunkPopulationHandler(resolve func(*http.Request) (Backend, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		world, space, err := ParseScope(r.URL.Query())
		x, xErr := strconv.ParseInt(r.PathValue("x"), 10, 64)
		y, yErr := strconv.ParseInt(r.PathValue("y"), 10, 64)
		grid := foundation.GridCoord{X: x, Y: y}
		if err != nil || xErr != nil || yErr != nil || !grid.Valid() {
			WriteError(w, ErrBadQuery)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), spatialTileReadTimeout)
		defer cancel()
		source, err := resolve(r.WithContext(ctx))
		if err != nil {
			WriteError(w, err)
			return
		}
		if reader, ok := source.(ChunkPopulationReader); ok {
			result, err := reader.ChunkPopulation(ctx, world, space, grid)
			reply(w, result, err)
			return
		}
		reader, ok := source.(ChunkPopulationWindowReader)
		if !ok {
			WriteError(w, ErrUnsupported)
			return
		}
		page, err := reader.ChunkPopulations(ctx, world, space, ChunkPopulationWindow{X: x, Y: y, Width: 1, Height: 1})
		if err != nil {
			WriteError(w, err)
			return
		}
		if !page.matches(world, space, "", ChunkPopulationWindow{X: x, Y: y, Width: 1, Height: 1}) {
			WriteError(w, ErrUnavailable)
			return
		}
		row := page.Chunks[0]
		reply(w, ChunkPopulation{InstanceID: page.InstanceID, WorldID: page.WorldID, SpaceID: page.SpaceID,
			X: x, Y: y, Bounds: row.Bounds, LogicalCount: row.LogicalCount, TopologyVersion: page.TopologyVersion,
			SampledAt: page.SampledAt, StorageCluster: page.StorageCluster, StorageRevision: page.StorageRevision}, nil)
	}
}

func (c *Client) ChunkPopulation(ctx context.Context, world foundation.WorldID, space foundation.SpaceID,
	grid foundation.GridCoord,
) (ChunkPopulation, error) {
	if !grid.Valid() {
		return ChunkPopulation{}, ErrBadQuery
	}
	path := "/spatial/chunks/" + strconv.FormatInt(grid.X, 10) + "/" + strconv.FormatInt(grid.Y, 10)
	var report ChunkPopulation
	if err := c.get(ctx, path, scope(world, space), &report); err != nil {
		return ChunkPopulation{}, err
	}
	if report.InstanceID == "" || (c.instance != "" && report.InstanceID != c.instance) ||
		report.WorldID != world || report.SpaceID != space || report.X != grid.X || report.Y != grid.Y ||
		!report.Bounds.Valid() || !report.Bounds.Owns(report.Bounds.Min) || report.TopologyVersion == 0 || report.SampledAt.IsZero() ||
		(report.StorageCluster == 0) != (report.StorageRevision == 0) {
		return ChunkPopulation{}, ErrUnavailable
	}
	return report, nil
}
