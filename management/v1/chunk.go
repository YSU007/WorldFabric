package v1

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"distributed_world_engine/engine/foundation"
)

const ChunkQuery = "chunk-metadata"
const ChunkPath = Prefix + "/chunk"

const (
	ChunkLocalState   = "local-map-state"
	ChunkDurableState = "durable-map-state"
)

// ChunkMetadata describes a map record without transferring its opaque bytes.
type ChunkMetadata struct {
	InstanceID string             `json:"instanceId"`
	WorldID    foundation.WorldID `json:"worldId"`
	SpaceID    foundation.SpaceID `json:"spaceId"`
	X          int64              `json:"x,string"`
	Y          int64              `json:"y,string"`
	Version    foundation.Version `json:"version,string"`
	Bytes      int                `json:"bytes"`
	Source     string             `json:"source"`
	SampledAt  time.Time          `json:"sampledAt"`
}

type ChunkInspector interface {
	InspectChunk(context.Context, foundation.WorldID, foundation.SpaceID, foundation.GridCoord) (ChunkMetadata, error)
}

func ChunkHandler(resolve func(*http.Request) (Backend, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		world, space, err := ParseScope(r.URL.Query())
		x, xErr := strconv.ParseInt(r.PathValue("x"), 10, 64)
		y, yErr := strconv.ParseInt(r.PathValue("y"), 10, 64)
		grid := foundation.GridCoord{X: x, Y: y}
		if err != nil || xErr != nil || yErr != nil || !grid.Valid() {
			WriteError(w, ErrBadQuery)
			return
		}
		source, err := resolve(r)
		if err != nil {
			WriteError(w, err)
			return
		}
		reader, ok := source.(ChunkInspector)
		if !ok {
			WriteError(w, ErrUnsupported)
			return
		}
		result, err := reader.InspectChunk(r.Context(), world, space, grid)
		reply(w, result, err)
	}
}

func (c *Client) InspectChunk(ctx context.Context, world foundation.WorldID, space foundation.SpaceID,
	grid foundation.GridCoord,
) (ChunkMetadata, error) {
	if !grid.Valid() {
		return ChunkMetadata{}, ErrBadQuery
	}
	path := "/chunk/" + strconv.FormatInt(grid.X, 10) + "/" + strconv.FormatInt(grid.Y, 10)
	var result ChunkMetadata
	if err := c.get(ctx, path, scope(world, space), &result); err != nil {
		return ChunkMetadata{}, err
	}
	if result.InstanceID == "" || (c.instance != "" && result.InstanceID != c.instance) ||
		result.WorldID != world || result.SpaceID != space || result.X != grid.X || result.Y != grid.Y ||
		result.Version == 0 || result.Bytes < 0 || result.SampledAt.IsZero() ||
		(result.Source != ChunkLocalState && result.Source != ChunkDurableState) {
		return ChunkMetadata{}, ErrUnavailable
	}
	return result, nil
}
