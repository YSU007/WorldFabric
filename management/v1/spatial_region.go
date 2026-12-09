package v1

import (
	"context"
	"encoding/json"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/spatial"
)

const (
	SpatialTileRegionQuery = "spatial-tile-region"
	SpatialTileZoomQuery   = "spatial-tile-zoom"
	targetTileScreenEdge   = 24
)

// WithSpatialTileRegionCapability advertises the bounded coordinate query
// when the handler exposes any supported spatial tile source.
func WithSpatialTileRegionCapability(c Capabilities) Capabilities {
	if !slices.Contains(c.Queries, SpatialTileRegionQuery) &&
		(slices.Contains(c.Queries, SpatialTilesQuery) || slices.Contains(c.Queries, WorkerSpatialTilesQuery) ||
			slices.Contains(c.Queries, CommittedSpatialTilesQuery)) {
		c.Queries = append(slices.Clone(c.Queries), SpatialTileRegionQuery)
	}
	if slices.Contains(c.Queries, SpatialTileRegionQuery) && !slices.Contains(c.Queries, SpatialTileZoomQuery) {
		c.Queries = append(slices.Clone(c.Queries), SpatialTileZoomQuery)
	}
	return c
}

// TileRegionQuery covers a world-coordinate region with existing complete
// tiles. Limit bounds one page; Offset is the next row-major tile ordinal.
type TileRegionQuery struct {
	World             foundation.WorldID
	Space             foundation.SpaceID
	Worker            foundation.NodeID
	AuthorityNode     foundation.NodeID
	GroupAuthority    bool
	RegionalAuthority bool
	GroupKind         bool
	GroupTimers       bool
	Committed         bool
	Kind              string
	Population        string
	Level             uint8
	Zoom              float64
	Bounds            foundation.Bounds
	Limit             uint16
	Offset            uint32
	Topology          uint64
}

// SpatialRegionPage samples one rectangular page. Next can be passed as the
// next Offset with the same query and TopologyVersion. Each page has its own
// publication revision; matching a topology does not freeze live counts.
type SpatialRegionPage struct {
	SpatialTilePage
	RegionBounds foundation.Bounds `json:"regionBounds"`
	TileDepth    uint8             `json:"tileDepth,omitempty"`
	Offset       uint32            `json:"offset"`
	Next         *uint32           `json:"next,omitempty"`
}

// Keep the region and its tile fields in the same JSON object.
func (p SpatialRegionPage) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		spatialTilePageWire
		RegionBounds foundation.Bounds `json:"regionBounds"`
		TileDepth    uint8             `json:"tileDepth,omitempty"`
		Offset       uint32            `json:"offset"`
		Next         *uint32           `json:"next,omitempty"`
	}{
		spatialTilePageWire: p.SpatialTilePage.wireFields(),
		RegionBounds:        p.RegionBounds,
		TileDepth:           p.TileDepth,
		Offset:              p.Offset,
		Next:                p.Next,
	})
}

func (q TileRegionQuery) base() TileQuery {
	return TileQuery{World: q.World, Space: q.Space, Worker: q.Worker, AuthorityNode: q.AuthorityNode, GroupAuthority: q.GroupAuthority, RegionalAuthority: q.RegionalAuthority, GroupKind: q.GroupKind, GroupTimers: q.GroupTimers, Committed: q.Committed,
		Kind: q.Kind, Population: q.Population, Level: q.Level, Width: 1, Height: 1}
}

func (q TileRegionQuery) validate() error {
	if err := q.base().Validate(); err != nil {
		return err
	}
	if q.Level > MaxTileLevel || q.Zoom < 0 || math.IsNaN(q.Zoom) || math.IsInf(q.Zoom, 0) ||
		q.Zoom != 0 && q.Level != 0 || !validTileBounds(q.Bounds) || q.Limit == 0 || q.Offset != 0 && q.Topology == 0 {
		return ErrBadQuery
	}
	if q.Limit > MaxTilePage {
		return ErrBudget
	}
	return nil
}

func parseTileRegion(values url.Values, parsed TileQuery) (TileRegionQuery, error) {
	if parsed.GroupCells {
		return TileRegionQuery{}, ErrUnsupported
	}
	for _, key := range []string{"x", "y", "width", "height"} {
		if values.Has(key) {
			return TileRegionQuery{}, ErrBadQuery
		}
	}
	if len(values["bounds"]) != 1 {
		return TileRegionQuery{}, ErrBadQuery
	}
	bounds, err := ParseTileRegionBounds(values.Get("bounds"))
	if err != nil {
		return TileRegionQuery{}, err
	}
	q := TileRegionQuery{World: parsed.World, Space: parsed.Space, Worker: parsed.Worker, AuthorityNode: parsed.AuthorityNode, GroupAuthority: parsed.GroupAuthority, RegionalAuthority: parsed.RegionalAuthority, GroupKind: parsed.GroupKind, GroupTimers: parsed.GroupTimers,
		Committed: parsed.Committed, Kind: parsed.Kind, Population: parsed.Population, Level: parsed.Level, Bounds: bounds, Limit: MaxTilePage}
	if raw, ok := values["zoom"]; ok {
		if values.Has("level") || len(raw) != 1 || len(raw[0]) > 32 {
			return TileRegionQuery{}, ErrBadQuery
		}
		q.Zoom, err = strconv.ParseFloat(raw[0], 64)
		if err != nil || q.Zoom <= 0 {
			return TileRegionQuery{}, ErrBadQuery
		}
	}
	for _, field := range []struct {
		name string
		bits int
		set  func(uint64)
	}{
		{"limit", 16, func(v uint64) { q.Limit = uint16(v) }},
		{"offset", 32, func(v uint64) { q.Offset = uint32(v) }},
		{"topology", 64, func(v uint64) { q.Topology = v }},
	} {
		if raw, ok := values[field.name]; ok {
			if len(raw) != 1 || len(raw[0]) > 20 {
				return TileRegionQuery{}, ErrBadQuery
			}
			n, err := strconv.ParseUint(raw[0], 10, field.bits)
			if err != nil {
				return TileRegionQuery{}, ErrBadQuery
			}
			field.set(n)
		}
	}
	return q, q.validate()
}

// ParseTileRegionBounds parses min-x,min-y,max-x,max-y in world units.
func ParseTileRegionBounds(value string) (foundation.Bounds, error) {
	if len(value) > 128 {
		return foundation.Bounds{}, ErrBadQuery
	}
	parts := strings.Split(value, ",")
	if len(parts) != 4 {
		return foundation.Bounds{}, ErrBadQuery
	}
	var numbers [4]float64
	for i, part := range parts {
		v, err := strconv.ParseFloat(part, 64)
		if err != nil {
			return foundation.Bounds{}, ErrBadQuery
		}
		numbers[i] = v
	}
	bounds := foundation.Bounds{Min: foundation.Vec2{X: numbers[0], Y: numbers[1]},
		Max: foundation.Vec2{X: numbers[2], Y: numbers[3]}}
	if !validTileBounds(bounds) {
		return foundation.Bounds{}, ErrBadQuery
	}
	return bounds, nil
}

// The hint is CSS pixels per world unit. Logarithms avoid overflow near
// large, valid coordinate spans and represent the same quadtree scale.
func (q TileRegionQuery) zoomLevel(bounds foundation.Bounds, depth uint8) uint8 {
	shortEdge := min(bounds.Max.X-bounds.Min.X, bounds.Max.Y-bounds.Min.Y)
	level := math.Log2(shortEdge) + math.Log2(q.Zoom) - math.Log2(targetTileScreenEdge)
	return uint8(max(0, min(float64(depth), math.Floor(level))))
}

func (q TileRegionQuery) window(world foundation.Bounds) (TileQuery, foundation.Bounds, *uint32, error) {
	clipped := foundation.Bounds{
		Min: foundation.Vec2{X: max(world.Min.X, q.Bounds.Min.X), Y: max(world.Min.Y, q.Bounds.Min.Y)},
		Max: foundation.Vec2{X: min(world.Max.X, q.Bounds.Max.X), Y: min(world.Max.Y, q.Bounds.Max.Y)},
	}
	region, err := spatial.CoverTileRange(world, clipped, q.Level)
	if err != nil {
		return TileQuery{}, foundation.Bounds{}, nil, ErrBadQuery
	}
	width := uint32(region.Width)
	total := width * uint32(region.Height)
	if q.Offset >= total {
		return TileQuery{}, foundation.Bounds{}, nil, ErrBadQuery
	}
	col, row := q.Offset%width, q.Offset/width
	tiles := q.base()
	tiles.X, tiles.Y = region.X+uint16(col), region.Y+uint16(row)
	tiles.Width = min(q.Limit, region.Width-uint16(col))
	if col == 0 && tiles.Width == region.Width {
		tiles.Height = min(q.Limit/tiles.Width, region.Height-uint16(row))
	}
	var next *uint32
	if n := q.Offset + uint32(tiles.Width)*uint32(tiles.Height); n < total {
		next = &n
	}
	return tiles, clipped, next, nil
}

func readSpatialTileRegion(ctx context.Context, backend Backend, reader SpatialTileReader, q TileRegionQuery) (SpatialRegionPage, error) {
	caps, err := backend.Capabilities(ctx)
	if err != nil {
		return SpatialRegionPage{}, err
	}
	idx := slices.IndexFunc(caps.Spaces, func(s Space) bool { return s.ID == q.Space })
	if caps.WorldID != q.World || idx < 0 {
		return SpatialRegionPage{}, ErrNotFound
	}
	space := caps.Spaces[idx]
	if space.SpatialTileDepth == 0 || q.Level > space.SpatialTileDepth {
		return SpatialRegionPage{}, ErrUnsupported
	}
	if q.Topology != 0 && q.Topology != space.TopologyVersion {
		return SpatialRegionPage{}, ErrConflict
	}
	var tileDepth uint8
	if q.Zoom != 0 {
		tileDepth = space.SpatialTileDepth
		q.Level = q.zoomLevel(space.Bounds, tileDepth)
	}
	window, clipped, next, err := q.window(space.Bounds)
	if err != nil {
		return SpatialRegionPage{}, err
	}
	page, err := reader.SpatialTiles(ctx, window)
	if err != nil {
		return SpatialRegionPage{}, err
	}
	if page.TopologyVersion != space.TopologyVersion || page.WorldBounds != space.Bounds {
		return SpatialRegionPage{}, ErrConflict
	}
	return SpatialRegionPage{SpatialTilePage: page, RegionBounds: clipped, TileDepth: tileDepth, Offset: q.Offset, Next: next}, nil
}

// SpatialTileRegion reads one bounded page from a world-coordinate region.
func (c *Client) SpatialTileRegion(ctx context.Context, q TileRegionQuery) (SpatialRegionPage, error) {
	if err := q.validate(); err != nil {
		return SpatialRegionPage{}, err
	}
	params := q.base().params()
	for _, key := range []string{"x", "y", "width", "height"} {
		params.Del(key)
	}
	coords := []float64{q.Bounds.Min.X, q.Bounds.Min.Y, q.Bounds.Max.X, q.Bounds.Max.Y}
	parts := make([]string, len(coords))
	for i, coord := range coords {
		parts[i] = strconv.FormatFloat(coord, 'g', -1, 64)
	}
	params.Set("bounds", strings.Join(parts, ","))
	if q.Zoom != 0 {
		params.Del("level")
		params.Set("zoom", strconv.FormatFloat(q.Zoom, 'g', -1, 64))
	}
	params.Set("limit", strconv.FormatUint(uint64(q.Limit), 10))
	if q.Offset != 0 {
		params.Set("offset", strconv.FormatUint(uint64(q.Offset), 10))
	}
	if q.Topology != 0 {
		params.Set("topology", strconv.FormatUint(q.Topology, 10))
	}
	var result SpatialRegionPage
	if err := c.get(ctx, "/spatial/tiles", params, &result); err != nil {
		return SpatialRegionPage{}, err
	}
	if q.Zoom != 0 {
		if result.TileDepth == 0 || result.TileDepth > MaxTileLevel || !validTileBounds(result.WorldBounds) {
			return SpatialRegionPage{}, ErrUnavailable
		}
		q.Level = q.zoomLevel(result.WorldBounds, result.TileDepth)
	} else if result.TileDepth != 0 {
		return SpatialRegionPage{}, ErrUnavailable
	}
	window, clipped, next, err := q.window(result.WorldBounds)
	if err != nil || result.Offset != q.Offset || result.RegionBounds != clipped ||
		!sameTileOffset(result.Next, next) || q.Topology != 0 && result.TopologyVersion != q.Topology ||
		!result.SpatialTilePage.Matches(window, c.instance) {
		return SpatialRegionPage{}, ErrUnavailable
	}
	return result, nil
}

func sameTileOffset(a, b *uint32) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
