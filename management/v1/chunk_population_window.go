package v1

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"distributed_world_engine/engine/foundation"
)

const MaxChunkPopulationWindow = 64

type ChunkPopulationWindow struct {
	X, Y          int64
	Width, Height int
}

func (q ChunkPopulationWindow) valid() bool {
	if q.Width < 1 || q.Height < 1 || q.Width > MaxChunkPopulationWindow/q.Height {
		return false
	}
	first := foundation.GridCoord{X: q.X, Y: q.Y}
	if !first.Valid() {
		return false
	}
	last := foundation.GridCoord{X: q.X + int64(q.Width-1), Y: q.Y + int64(q.Height-1)}
	return last.Valid()
}

type ChunkPopulationWindowRow struct {
	X            int64             `json:"x,string"`
	Y            int64             `json:"y,string"`
	Bounds       foundation.Bounds `json:"bounds"`
	LogicalCount uint64            `json:"logicalCount,string"`
}

type ChunkPopulationPage struct {
	InstanceID      string                     `json:"instanceId"`
	WorldID         foundation.WorldID         `json:"worldId"`
	SpaceID         foundation.SpaceID         `json:"spaceId"`
	TopologyVersion uint64                     `json:"topologyVersion,string"`
	StorageCluster  uint64                     `json:"storageCluster,string,omitempty"`
	StorageRevision uint64                     `json:"storageRevision,string,omitempty"`
	SampledAt       time.Time                  `json:"sampledAt"`
	Chunks          []ChunkPopulationWindowRow `json:"chunks"`
}

type ChunkPopulationWindowReader interface {
	ChunkPopulations(context.Context, foundation.WorldID, foundation.SpaceID, ChunkPopulationWindow) (ChunkPopulationPage, error)
}

func ChunkPopulationWindowHandler(resolve func(*http.Request) (Backend, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		values := r.URL.Query()
		world, space, err := ParseScope(values)
		if err != nil || len(values["x"]) != 1 || len(values["y"]) != 1 || len(values["width"]) != 1 || len(values["height"]) != 1 {
			WriteError(w, ErrBadQuery)
			return
		}
		x, xErr := strconv.ParseInt(values.Get("x"), 10, 64)
		y, yErr := strconv.ParseInt(values.Get("y"), 10, 64)
		width, widthErr := strconv.Atoi(values.Get("width"))
		height, heightErr := strconv.Atoi(values.Get("height"))
		query := ChunkPopulationWindow{X: x, Y: y, Width: width, Height: height}
		if xErr != nil || yErr != nil || widthErr != nil || heightErr != nil || !query.valid() {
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
		reader, ok := source.(ChunkPopulationWindowReader)
		if !ok {
			WriteError(w, ErrUnsupported)
			return
		}
		result, err := reader.ChunkPopulations(ctx, world, space, query)
		reply(w, result, err)
	}
}

func (c *Client) ChunkPopulations(ctx context.Context, world foundation.WorldID, space foundation.SpaceID,
	query ChunkPopulationWindow,
) (ChunkPopulationPage, error) {
	if !query.valid() {
		return ChunkPopulationPage{}, ErrBadQuery
	}
	values := scope(world, space)
	values.Set("x", strconv.FormatInt(query.X, 10))
	values.Set("y", strconv.FormatInt(query.Y, 10))
	values.Set("width", strconv.Itoa(query.Width))
	values.Set("height", strconv.Itoa(query.Height))
	var sample ChunkPopulationPage
	if err := c.get(ctx, "/spatial/chunks", values, &sample); err != nil {
		return ChunkPopulationPage{}, err
	}
	if !sample.matches(world, space, c.instance, query) {
		return ChunkPopulationPage{}, ErrUnavailable
	}
	return sample, nil
}

func (sample ChunkPopulationPage) matches(world foundation.WorldID, space foundation.SpaceID, instance string, query ChunkPopulationWindow) bool {
	if sample.InstanceID == "" || (instance != "" && sample.InstanceID != instance) ||
		sample.WorldID != world || sample.SpaceID != space || sample.TopologyVersion == 0 ||
		sample.SampledAt.IsZero() || len(sample.Chunks) != query.Width*query.Height ||
		(sample.StorageCluster == 0) != (sample.StorageRevision == 0) {
		return false
	}
	for i, row := range sample.Chunks {
		if row.X != query.X+int64(i%query.Width) || row.Y != query.Y+int64(i/query.Width) ||
			!row.Bounds.Valid() || !row.Bounds.Owns(row.Bounds.Min) {
			return false
		}
	}
	return true
}
