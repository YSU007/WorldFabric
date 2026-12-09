package v1

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/spatial"
)

const (
	ActiveSpatialTilesMetric                = "spatial.tiles.active"
	ActiveCommittedTilesMetric              = "spatial.committed.tiles.active"
	SpatialTileMaintenanceMetric            = "spatial.tiles.maintenance.operations"
	CommittedTileCacheHitsMetric            = "spatial.tiles.committed.cache_hits"
	CommittedTileCacheMissesMetric          = "spatial.tiles.committed.cache_misses"
	CommittedTileMaterializationDelayMetric = "spatial.tiles.committed.materialization_delay"
	CommittedTileRevisionLagMetric          = "spatial.tiles.committed.revision_lag"
	CommittedTileLastChangedLeavesMetric    = "spatial.tiles.committed.last_changed_leaves"
	SpatialTileMaintenanceNS                = "spatial.tiles.maintenance.elapsed"
)

const (
	SpatialTilesQuery                   = "spatial-tiles"
	SpatialTileKindsQuery               = "spatial-tile-kinds"
	SpatialTileMoversQuery              = "spatial-tile-movers"
	TileScheduledMovers                 = "scheduled-movers"
	TileScheduledPositionMovers         = "scheduled-position-movers"
	SpatialTilePlanMoversQuery          = "spatial-tile-plan-movers"
	TileCommittedMovers                 = "committed-movers"
	TileCommittedPositionMovers         = "committed-position-movers"
	CommittedSpatialTilePlanMoversQuery = "committed-spatial-tile-plan-movers"
	CommittedSpatialTileMoversQuery     = "committed-spatial-tile-movers"
	SpatialTileKindCountsQuery          = "spatial-tile-kind-counts"
	CommittedSpatialTileKindsQuery      = "committed-spatial-tile-kinds"
	CommittedSpatialTileKindCountsQuery = "committed-spatial-tile-kind-counts"
	WorkerSpatialTilesQuery             = "worker-spatial-tiles"
	CommittedSpatialTilesQuery          = "committed-spatial-tiles"
	AuthoritySpatialTilesQuery          = "committed-authority-spatial-tiles"
	SpatialAuthorityCountsQuery         = "spatial-authority-counts"
	SpatialRegionAuthorityCountsQuery   = "spatial-region-authority-counts"
	SpatialRegionTimerCountsQuery       = "spatial-region-timer-counts"
	AuthorityCountTileWindow            = "tile-window"
	SpatialCellCountsQuery              = "spatial-cell-counts"
	MaxSpatialAuthorityCounts           = 512
	SpatialTilesPath                    = Prefix + "/spatial/tiles"
	MaxTileLevel                        = spatial.MaxTileDepth
	MaxTilePage                         = spatial.MaxTilePage
	spatialTileReadTimeout              = 2 * time.Second
)

type TileQuery struct {
	World             foundation.WorldID
	Space             foundation.SpaceID
	Worker            foundation.NodeID
	AuthorityNode     foundation.NodeID
	GroupAuthority    bool
	RegionalAuthority bool
	GroupCells        bool
	GroupTimers       bool
	GroupKind         bool
	Committed         bool
	Kind              string
	Population        string
	Level             uint8
	X, Y              uint16
	Width, Height     uint16
}

func (q TileQuery) Validate() error {
	if q.World == "" || q.Space == "" || len(q.Worker) > 256 || q.Committed && q.Worker != "" {
		return ErrBadQuery
	}
	if q.GroupTimers && (!q.Committed || q.Kind != "" || q.AuthorityNode != "" || q.GroupAuthority || q.GroupKind || q.GroupCells) {
		return ErrBadQuery
	}
	if q.RegionalAuthority && !q.GroupAuthority {
		return ErrBadQuery
	}
	if (q.AuthorityNode != "" || q.GroupAuthority) && (!q.Committed || q.Kind != "" || len(q.AuthorityNode) > 256 ||
		q.AuthorityNode != "" && q.GroupAuthority) {
		return ErrBadQuery
	}
	if q.GroupCells && (!q.Committed || q.GroupKind || q.GroupAuthority || q.Kind != "" || q.AuthorityNode != "" ||
		q.Level != 0 || q.Width != 1 || q.Height != 1) {
		return ErrBadQuery
	}
	if q.GroupKind && (q.Kind != "" || q.Worker != "" || q.AuthorityNode != "" || q.GroupAuthority) || q.Kind != "" && !spatial.ValidTileKind(q.Kind) {
		return ErrBadQuery
	}
	committedPopulation := q.Population == TileCommittedMovers || q.Population == TileCommittedPositionMovers
	if q.Population != "" && (q.Population != TileScheduledMovers && q.Population != TileScheduledPositionMovers && !committedPopulation ||
		committedPopulation != q.Committed || q.Worker != "" || q.Kind != "" || q.GroupKind ||
		q.GroupAuthority || q.AuthorityNode != "" || q.GroupCells || q.GroupTimers) {
		return ErrBadQuery
	}
	err := q.Window().Validate(MaxTileLevel)
	if errors.Is(err, spatial.ErrTileBudget) {
		return ErrBudget
	}
	if err != nil {
		return ErrBadQuery
	}
	return nil
}

func (q TileQuery) Window() spatial.TileRange {
	return spatial.TileRange{Level: q.Level, X: q.X, Y: q.Y, Width: q.Width, Height: q.Height}
}

type SpatialTile struct {
	X              uint16            `json:"x"`
	Y              uint16            `json:"y"`
	Bounds         foundation.Bounds `json:"bounds"`
	LogicalCount   uint64            `json:"logicalCount,string"`
	ProjectedCount uint64            `json:"projectedCount,string,omitempty"`
}

// A source identifies the publication represented in a sampled tile page.
type SpatialTileSource struct {
	WorkerID    foundation.NodeID `json:"workerId"`
	InstanceID  string            `json:"instanceId"`
	Revision    uint64            `json:"revision,string"`
	Publication uint64            `json:"publication,string"`
	SampledAt   time.Time         `json:"sampledAt"`
}

type SpatialAuthorityCount struct {
	NodeID foundation.NodeID `json:"nodeId"`
	Count  uint64            `json:"count,string"`
}

type SpatialTileKindCount struct {
	Kind  string `json:"kind"`
	Count uint64 `json:"count,string"`
}

// SpatialTileKindCounts covers the returned complete tiles, including
// configured kinds with zero count and entities outside the configured set.
type SpatialTileKindCounts struct {
	Kinds []SpatialTileKindCount `json:"kinds"`
	Other uint64                 `json:"other,string"`
}

// SpatialTileWorkerCounts is the distribution by configured owner of each
// entity's current physical Cell. It is not a Worker connectivity sample.
type SpatialTileWorkerCounts struct {
	Workers []SpatialAuthorityCount `json:"workers"`
}

type SpatialTilePage struct {
	InstanceID               string                          `json:"instanceId"`
	WorldID                  foundation.WorldID              `json:"worldId"`
	SpaceID                  foundation.SpaceID              `json:"spaceId"`
	Level                    uint8                           `json:"level"`
	AuthorityNode            foundation.NodeID               `json:"authorityNode,omitempty"`
	AuthorityCounts          []SpatialAuthorityCount         `json:"authorityCounts,omitempty"`
	AuthorityCountsScope     string                          `json:"authorityCountsScope,omitempty"`
	SpatialWorkerCounts      *SpatialTileWorkerCounts        `json:"spatialWorkerCounts,omitempty"`
	EntityKind               string                          `json:"entityKind,omitempty"`
	Population               string                          `json:"population,omitempty"`
	KindCounts               *SpatialTileKindCounts          `json:"kindCounts,omitempty"`
	CellPopulations          []WorldCellPopulation           `json:"cellPopulations,omitempty"`
	PlannedMovers            *uint64                         `json:"plannedMovers,string,omitempty"`
	CommittedMovers          *uint64                         `json:"committedMovers,string,omitempty"`
	PersistentTimers         *WorldPersistentTimerPopulation `json:"persistentTimers,omitempty"`
	RegionalPersistentTimers *uint64                         `json:"regionalPersistentTimers,string,omitempty"`
	WorldBounds              foundation.Bounds               `json:"worldBounds"`
	StorageCluster           uint64                          `json:"storageClusterId,string,omitempty"`
	TopologyVersion          uint64                          `json:"topologyVersion,string"`
	Revision                 uint64                          `json:"revision,string"`
	LogicalCount             uint64                          `json:"logicalCount,string"`
	SampledAt                time.Time                       `json:"sampledAt"`
	Coverage                 string                          `json:"coverage"`
	Consistency              string                          `json:"consistency"`
	Sources                  []SpatialTileSource             `json:"sources,omitempty"`
	MissingWorkers           []foundation.NodeID             `json:"missingWorkers,omitempty"`
	ProjectedCount           uint64                          `json:"projectedCount,string,omitempty"`
	Tiles                    []SpatialTile                   `json:"tiles"`
}

type spatialTilePageJSON SpatialTilePage

type spatialTilePageWire struct {
	spatialTilePageJSON
	AuthorityCounts *[]SpatialAuthorityCount `json:"authorityCounts,omitempty"`
}

// Authority counts are absent when they were not requested, and [] when the
// requested sample has no owners. Go 1.23 requires a pointer to encode both.
func (p SpatialTilePage) wireFields() spatialTilePageWire {
	wire := spatialTilePageWire{spatialTilePageJSON: spatialTilePageJSON(p)}
	if p.AuthorityCounts != nil {
		wire.AuthorityCounts = &p.AuthorityCounts
	}
	return wire
}

func (p SpatialTilePage) MarshalJSON() ([]byte, error) {
	return json.Marshal(p.wireFields())
}

const (
	TileCoverageComplete          = "complete"
	TileCoveragePartial           = "partial"
	TileCoverageWorker            = "worker"
	TileConsistencySpace          = "atomic-space"
	TileConsistencyPublication    = "worker-publication"
	TileConsistencyFixedOwnership = "fixed-owner-publications"
	TileConsistencyCommitted      = "committed-authority"
)

type SpatialTileReader interface {
	SpatialTiles(context.Context, TileQuery) (SpatialTilePage, error)
}

func parseTileQuery(values url.Values) (TileQuery, error) {
	world, space, err := ParseScope(values)
	if err != nil {
		return TileQuery{}, err
	}
	if len(values["worker"]) > 1 || (values.Has("worker") && values.Get("worker") == "") {
		return TileQuery{}, ErrBadQuery
	}
	if len(values["authority"]) > 1 || values.Has("authority") && values.Get("authority") == "" {
		return TileQuery{}, ErrBadQuery
	}
	group := values.Get("group")
	if values.Has("group") && (len(values["group"]) != 1 || group != "authority" && group != "region-authority" && group != "region-timers" && group != "kind" && group != "cell") {
		return TileQuery{}, ErrBadQuery
	}
	if values.Has("view") && (len(values["view"]) != 1 || values.Get("view") != "committed") {
		return TileQuery{}, ErrBadQuery
	}
	if len(values["kind"]) > 1 || values.Has("kind") && values.Get("kind") == "" {
		return TileQuery{}, ErrBadQuery
	}
	if values.Has("population") && (len(values["population"]) != 1 || values.Get("population") == "") {
		return TileQuery{}, ErrBadQuery
	}
	q := TileQuery{Population: values.Get("population"), World: world, Space: space, Worker: foundation.NodeID(values.Get("worker")), Kind: values.Get("kind"),
		AuthorityNode: foundation.NodeID(values.Get("authority")), GroupAuthority: group == "authority" || group == "region-authority", RegionalAuthority: group == "region-authority", GroupKind: group == "kind", GroupCells: group == "cell", GroupTimers: group == "region-timers", Committed: values.Get("view") == "committed", Width: 1, Height: 1}
	var level uint16
	for name, target := range map[string]*uint16{"level": &level, "x": &q.X, "y": &q.Y, "width": &q.Width, "height": &q.Height} {
		raw, present := values[name]
		if !present {
			continue
		}
		if len(raw) != 1 || len(raw[0]) > 5 {
			return TileQuery{}, ErrBadQuery
		}
		n, err := strconv.ParseUint(raw[0], 10, 16)
		if err != nil {
			return TileQuery{}, ErrBadQuery
		}
		*target = uint16(n)
	}
	if level > MaxTileLevel {
		return TileQuery{}, ErrBadQuery
	}
	q.Level = uint8(level)
	return q, q.Validate()
}

func SpatialTilesHandler(resolve func(*http.Request) (Backend, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		values := r.URL.Query()
		q, err := parseTileQuery(values)
		if err != nil {
			WriteError(w, err)
			return
		}
		useRegion := values.Has("bounds")
		var region TileRegionQuery
		if useRegion {
			region, err = parseTileRegion(values, q)
		} else if values.Has("limit") || values.Has("offset") || values.Has("topology") || values.Has("zoom") {
			err = ErrBadQuery
		}
		if err != nil {
			WriteError(w, err)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), spatialTileReadTimeout)
		defer cancel()
		source, err := resolve(r.WithContext(ctx))
		if failure := ctx.Err(); failure != nil {
			err = failure
		}
		if err != nil {
			WriteError(w, err)
			return
		}
		reader, ok := source.(SpatialTileReader)
		if !ok {
			WriteError(w, ErrUnsupported)
			return
		}
		var result any
		if useRegion {
			result, err = readSpatialTileRegion(ctx, source, reader, region)
		} else {
			result, err = reader.SpatialTiles(ctx, q)
		}
		if failure := ctx.Err(); failure != nil {
			err = failure
		}
		reply(w, result, err)
	}
}

func (q TileQuery) params() url.Values {
	values := scope(q.World, q.Space)
	if q.Worker != "" {
		values.Set("worker", string(q.Worker))
	}
	if q.AuthorityNode != "" {
		values.Set("authority", string(q.AuthorityNode))
	}
	if q.RegionalAuthority {
		values.Set("group", "region-authority")
	} else if q.GroupAuthority {
		values.Set("group", "authority")
	} else if q.GroupKind {
		values.Set("group", "kind")
	} else if q.GroupCells {
		values.Set("group", "cell")
	} else if q.GroupTimers {
		values.Set("group", "region-timers")
	}
	if q.Committed {
		values.Set("view", "committed")
	}
	if q.Kind != "" {
		values.Set("kind", q.Kind)
	}
	if q.Population != "" {
		values.Set("population", q.Population)
	}
	for name, n := range map[string]uint16{"level": uint16(q.Level), "x": q.X, "y": q.Y, "width": q.Width, "height": q.Height} {
		values.Set(name, strconv.FormatUint(uint64(n), 10))
	}
	return values
}

func (c *Client) SpatialTiles(ctx context.Context, q TileQuery) (SpatialTilePage, error) {
	if err := q.Validate(); err != nil {
		return SpatialTilePage{}, err
	}
	var result SpatialTilePage
	if err := c.get(ctx, "/spatial/tiles", q.params(), &result); err != nil {
		return SpatialTilePage{}, err
	}
	if !result.Matches(q, c.instance) {
		return SpatialTilePage{}, ErrUnavailable
	}
	return result, nil
}

// Matches validates the tile window and its stated observation scope.
func (p SpatialTilePage) Matches(q TileQuery, instance string) bool {
	if p.InstanceID == "" || (instance != "" && p.InstanceID != instance) || p.WorldID != q.World || p.SpaceID != q.Space ||
		p.Level != q.Level || p.AuthorityNode != q.AuthorityNode || p.EntityKind != q.Kind || p.Population != q.Population || p.SampledAt.IsZero() || !validTileBounds(p.WorldBounds) || p.Revision == 0 || p.TopologyVersion == 0 ||
		(q.Committed && p.Consistency != TileConsistencyCommitted) ||
		((q.Kind != "" || q.Population != "") && !q.Committed && p.Consistency != TileConsistencySpace) ||
		len(p.Tiles) != int(q.Width)*int(q.Height) || !p.validSources(q.Worker) || (q.RegionalAuthority != (p.AuthorityCountsScope == AuthorityCountTileWindow)) ||
		p.AuthorityCountsScope != "" && p.AuthorityCountsScope != AuthorityCountTileWindow || q.GroupTimers != (p.RegionalPersistentTimers != nil) || (q.GroupCells != (p.CellPopulations != nil)) ||
		!(WorldSpaceSample{LogicalCount: p.LogicalCount, CellPopulations: p.CellPopulations, PersistentTimers: p.PersistentTimers}).validCellPopulations() ||
		p.PlannedMovers != nil && (!q.GroupCells || *p.PlannedMovers > p.LogicalCount) ||
		p.CommittedMovers != nil && (!q.GroupCells || *p.CommittedMovers > p.LogicalCount) {
		return false
	}
	published := p.Consistency == TileConsistencyPublication
	count := p.LogicalCount
	if published {
		if count != 0 {
			return false
		}
		count = p.ProjectedCount
	} else if p.ProjectedCount != 0 {
		return false
	}
	var total uint64
	for i, tile := range p.Tiles {
		if tile.X != q.X+uint16(i%int(q.Width)) || tile.Y != q.Y+uint16(i/int(q.Width)) ||
			!validTileBounds(tile.Bounds) || !p.WorldBounds.Contains(tile.Bounds.Min) || !p.WorldBounds.Contains(tile.Bounds.Max) {
			return false
		}
		n := tile.LogicalCount
		if published {
			if n != 0 {
				return false
			}
			n = tile.ProjectedCount
		} else if tile.ProjectedCount != 0 {
			return false
		}
		if n > count-total {
			return false
		}
		total += n
	}
	side := uint16(1) << q.Level
	authorityTotal := p.LogicalCount
	if q.RegionalAuthority {
		authorityTotal = total
	}
	if p.SpatialWorkerCounts != nil && (!q.RegionalAuthority ||
		!validTileNodeDistribution(p.SpatialWorkerCounts.Workers, total)) {
		return false
	}
	return (q.Width != side || q.Height != side || total == count) && p.validKindCounts(q.GroupKind, total) &&
		p.validAuthorityCounts(q.GroupAuthority, authorityTotal)
}

func (p SpatialTilePage) validKindCounts(wanted bool, windowTotal uint64) bool {
	counts := p.KindCounts
	if !wanted {
		return counts == nil
	}
	if counts == nil || len(counts.Kinds) == 0 || len(counts.Kinds) > spatial.MaxTileKinds ||
		(p.Consistency != TileConsistencySpace && p.Consistency != TileConsistencyCommitted) || counts.Other > windowTotal {
		return false
	}
	var previous string
	remaining := windowTotal - counts.Other
	for _, kind := range counts.Kinds {
		if kind.Kind <= previous || !spatial.ValidTileKind(kind.Kind) || kind.Count > remaining {
			return false
		}
		previous = kind.Kind
		remaining -= kind.Count
	}
	return remaining == 0
}

func (p SpatialTilePage) validAuthorityCounts(wanted bool, population uint64) bool {
	if !wanted {
		return p.AuthorityCounts == nil
	}
	return p.Consistency == TileConsistencyCommitted && validTileNodeDistribution(p.AuthorityCounts, population)
}

func validTileNodeDistribution(groups []SpatialAuthorityCount, population uint64) bool {
	if groups == nil || len(groups) > MaxSpatialAuthorityCounts {
		return false
	}
	var total uint64
	var prior foundation.NodeID
	for _, group := range groups {
		if group.NodeID <= prior || len(group.NodeID) > 256 || group.Count == 0 || group.Count > population-total {
			return false
		}
		prior = group.NodeID
		total += group.Count
	}
	return total == population
}

func (p SpatialTilePage) validSources(worker foundation.NodeID) bool {
	if (p.StorageCluster != 0) != (p.Consistency == TileConsistencyCommitted) {
		return false
	}
	switch p.Consistency {
	case TileConsistencyCommitted:
		if p.Coverage != TileCoverageComplete || worker != "" || len(p.Sources) != 1 || len(p.MissingWorkers) != 0 ||
			p.Sources[0].Revision != p.Revision || p.Sources[0].Publication != 0 {
			return false
		}
	case TileConsistencySpace:
		return p.Coverage == TileCoverageComplete && worker == "" && len(p.Sources) == 0 && len(p.MissingWorkers) == 0
	case TileConsistencyPublication:
		if p.Coverage != TileCoverageWorker || len(p.Sources) != 1 || len(p.MissingWorkers) != 0 ||
			worker != "" && p.Sources[0].WorkerID != worker {
			return false
		}
	case TileConsistencyFixedOwnership:
		if worker != "" || len(p.Sources) == 0 || (p.Coverage != TileCoverageComplete && p.Coverage != TileCoveragePartial) ||
			(p.Coverage == TileCoverageComplete) != (len(p.MissingWorkers) == 0) {
			return false
		}
	default:
		return false
	}
	if len(p.Sources)+len(p.MissingWorkers) > 512 {
		return false
	}
	seen := make(map[foundation.NodeID]bool, len(p.Sources)+len(p.MissingWorkers))
	first := p.Sources[0].SampledAt
	for _, sample := range p.Sources {
		if sample.WorkerID == "" || sample.InstanceID == "" || sample.Revision == 0 || sample.SampledAt.IsZero() || seen[sample.WorkerID] {
			return false
		}
		if sample.SampledAt.Before(first) {
			first = sample.SampledAt
		}
		seen[sample.WorkerID] = true
	}
	for _, id := range p.MissingWorkers {
		if id == "" || seen[id] {
			return false
		}
		seen[id] = true
	}
	return first.Equal(p.SampledAt)
}

func validTileBounds(b foundation.Bounds) bool {
	return b.Valid() && b.Min.X < b.Max.X && b.Min.Y < b.Max.Y
}
