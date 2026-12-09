package v1

import (
	"context"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"distributed_world_engine/engine/foundation"
)

const (
	WorldOverviewQuery             = "world-overview"
	PositionedTimerPopulationQuery = "positioned-timer-population"
	WorldOverviewPath              = Prefix + "/worlds/overview"
	WorldOverviewSamples           = "independent-space-samples"
	MaxWorldOverviewSpaces         = 64
	MaxWorldPopulationCells        = 64
)

type WorldSpaceSample struct {
	SpaceID           foundation.SpaceID              `json:"spaceId"`
	Bounds            foundation.Bounds               `json:"bounds"`
	TopologyVersion   uint64                          `json:"topologyVersion,string"`
	LogicalCount      uint64                          `json:"logicalCount,string"`
	ScheduledMovers   *uint64                         `json:"scheduledMovers,string,omitempty"`
	PlannedMovers     *uint64                         `json:"plannedMovers,string,omitempty"`
	CommittedMovers   *uint64                         `json:"committedMovers,string,omitempty"`
	PendingCommands   *uint64                         `json:"pendingCommands,string,omitempty"`
	PositionedTimers  *uint64                         `json:"positionedTimers,string,omitempty"`
	PersistentTimers  *WorldPersistentTimerPopulation `json:"persistentTimers,omitempty"`
	OpenObservers     *uint64                         `json:"openObservers,string,omitempty"`
	Revision          uint64                          `json:"revision,string,omitempty"`
	SourceConnection  string                          `json:"sourceConnection,omitempty"`
	SourceInstance    string                          `json:"sourceInstance,omitempty"`
	SampledAt         time.Time                       `json:"sampledAt"`
	CellPopulations   []WorldCellPopulation           `json:"cellPopulations,omitempty"`
	WorkerPopulations []WorldWorkerPopulation         `json:"workerPopulations,omitempty"`
}

type WorldCellPopulation struct {
	Cell           foundation.CellID `json:"cellId"`
	Worker         foundation.NodeID `json:"workerId,omitempty"`
	SpatialCount   uint64            `json:"spatialCount,string"`
	AuthorityCount uint64            `json:"authorityCount,string"`
	PendingTimers  *uint64           `json:"pendingTimers,string,omitempty"`
}

// WorldPersistentTimerPopulation counts committed timers grouped by the
// spatial Cell of each live target at the same storage revision.
type WorldPersistentTimerPopulation struct {
	Total uint64                      `json:"total,string"`
	Cells []WorldCellPersistentTimers `json:"cells"`
}

type WorldCellPersistentTimers struct {
	Cell  foundation.CellID `json:"cellId"`
	Count uint64            `json:"count,string"`
}

type WorldWorkerPopulation struct {
	Worker         foundation.NodeID `json:"workerId"`
	SpatialCount   uint64            `json:"spatialCount,string"`
	AuthorityCount uint64            `json:"authorityCount,string"`
}

// groupWorldWorkers derives the Worker totals from the same committed Cell
// roster. A local or older source can provide Cell counts without a Worker roster.
func groupWorldWorkers(cells []WorldCellPopulation) []WorldWorkerPopulation {
	if len(cells) == 0 {
		return nil
	}
	counts := make(map[foundation.NodeID]WorldWorkerPopulation)
	for _, cell := range cells {
		if cell.Worker == "" {
			return nil
		}
		total := counts[cell.Worker]
		total.Worker = cell.Worker
		total.SpatialCount += cell.SpatialCount
		total.AuthorityCount += cell.AuthorityCount
		counts[cell.Worker] = total
	}
	result := make([]WorldWorkerPopulation, 0, len(counts))
	for _, count := range counts {
		result = append(result, count)
	}
	slices.SortFunc(result, func(a, b WorldWorkerPopulation) int { return strings.Compare(string(a.Worker), string(b.Worker)) })
	return result
}

type WorldOverview struct {
	InstanceID    string               `json:"instanceId"`
	WorldID       foundation.WorldID   `json:"worldId"`
	Consistency   string               `json:"consistency"`
	Coverage      string               `json:"coverage"`
	KnownCount    uint64               `json:"knownLogicalCount,string"`
	Spaces        []WorldSpaceSample   `json:"spaces"`
	MissingSpaces []foundation.SpaceID `json:"missingSpaces"`
}

// WorldOverviewFromRoot reports the Space only when its unfiltered root
// covers the entire logical population. Unknown coverage stays missing.
func WorldOverviewFromRoot(world foundation.WorldID, space foundation.SpaceID, instance string, root SpatialTilePage) WorldOverview {
	out := WorldOverview{
		InstanceID: instance, WorldID: world, Consistency: WorldOverviewSamples,
		Coverage: TileCoveragePartial, Spaces: []WorldSpaceSample{}, MissingSpaces: []foundation.SpaceID{},
	}
	query := TileQuery{World: world, Space: space, Width: 1, Height: 1, Committed: root.Consistency == TileConsistencyCommitted, GroupCells: root.CellPopulations != nil}
	if root.Coverage != TileCoverageComplete || !root.Matches(query, instance) || root.Tiles[0].Bounds != root.WorldBounds {
		out.MissingSpaces = append(out.MissingSpaces, space)
		return out
	}
	out.Coverage, out.KnownCount = TileCoverageComplete, root.LogicalCount
	out.Spaces = append(out.Spaces, WorldSpaceSample{
		SpaceID: space, Bounds: root.WorldBounds, TopologyVersion: root.TopologyVersion,
		LogicalCount: root.LogicalCount, SampledAt: root.SampledAt, Revision: root.Revision, CellPopulations: root.CellPopulations,
		WorkerPopulations: groupWorldWorkers(root.CellPopulations), PersistentTimers: root.PersistentTimers,
		PlannedMovers: root.PlannedMovers, CommittedMovers: root.CommittedMovers,
	})
	return out
}

// SupportsWorldCellCounts reports whether the complete roster fits the wire budget.
func SupportsWorldCellCounts(cells []Cell) bool {
	if len(cells) == 0 || len(cells) > MaxWorldPopulationCells {
		return false
	}
	for _, cell := range cells {
		if !validWorldCellID(cell.ID) || !validWorldWorkerID(cell.Worker) {
			return false
		}
	}
	return true
}

func validWorldCellID(id foundation.CellID) bool {
	return id != "" && len(id) <= 128 && utf8.ValidString(string(id))
}

func validWorldWorkerID(id foundation.NodeID) bool {
	return len(id) <= 256 && utf8.ValidString(string(id))
}

type WorldOverviewReader interface {
	WorldOverview(context.Context, foundation.WorldID) (WorldOverview, error)
}

// ParseWorldScope validates the World dimension independently of a Space.
func ParseWorldScope(values url.Values) (foundation.WorldID, error) {
	world := values["world"]
	if len(world) != 1 || world[0] == "" || len(world[0]) > 128 || !utf8.ValidString(world[0]) {
		return "", ErrBadQuery
	}
	return foundation.WorldID(world[0]), nil
}

func WorldOverviewHandler(resolve func(*http.Request) (Backend, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		values := r.URL.Query()
		world, err := ParseWorldScope(values)
		if err != nil || values.Has("space") {
			WriteError(w, ErrBadQuery)
			return
		}
		backend, err := resolve(r)
		if err != nil {
			WriteError(w, err)
			return
		}
		reader, ok := backend.(WorldOverviewReader)
		if !ok {
			WriteError(w, ErrUnsupported)
			return
		}
		result, err := reader.WorldOverview(r.Context(), world)
		reply(w, result, err)
	}
}

func (c *Client) WorldOverview(ctx context.Context, world foundation.WorldID) (WorldOverview, error) {
	var result WorldOverview
	values := url.Values{"world": {string(world)}}
	if _, err := ParseWorldScope(values); err != nil {
		return result, err
	}
	if err := c.get(ctx, "/worlds/overview", values, &result); err != nil {
		return WorldOverview{}, err
	}
	if !result.Matches(world, c.instance) {
		return WorldOverview{}, ErrUnavailable
	}
	return result, nil
}

func (r WorldOverview) Matches(world foundation.WorldID, instance string) bool {
	count := len(r.Spaces) + len(r.MissingSpaces)
	if r.WorldID != world || r.InstanceID == "" || instance != "" && instance != r.InstanceID ||
		r.Consistency != WorldOverviewSamples || count == 0 || count > MaxWorldOverviewSpaces ||
		(len(r.MissingSpaces) == 0 && r.Coverage != TileCoverageComplete) ||
		(len(r.MissingSpaces) != 0 && r.Coverage != TileCoveragePartial) {
		return false
	}
	seen := make(map[foundation.SpaceID]bool, count)
	var known uint64
	for _, sample := range r.Spaces {
		if sample.SpaceID == "" || seen[sample.SpaceID] || !sample.Bounds.Valid() || sample.TopologyVersion == 0 ||
			sample.SampledAt.IsZero() || (sample.SourceConnection == "") != (sample.SourceInstance == "") ||
			len(sample.SourceConnection) > 48 || len(sample.SourceInstance) > 128 ||
			(sample.ScheduledMovers != nil && *sample.ScheduledMovers > sample.LogicalCount) ||
			(sample.PlannedMovers != nil && *sample.PlannedMovers > sample.LogicalCount) ||
			(sample.CommittedMovers != nil && (sample.Revision == 0 || *sample.CommittedMovers > sample.LogicalCount)) ||
			sample.LogicalCount > math.MaxUint64-known || !sample.validCellPopulations() ||
			!slices.Equal(sample.WorkerPopulations, groupWorldWorkers(sample.CellPopulations)) {
			return false
		}
		seen[sample.SpaceID] = true
		known += sample.LogicalCount
	}
	for _, id := range r.MissingSpaces {
		if id == "" || seen[id] {
			return false
		}
		seen[id] = true
	}
	return known == r.KnownCount
}

func (sample WorldSpaceSample) validCellPopulations() bool {
	if sample.CellPopulations == nil {
		return sample.PositionedTimers == nil && sample.PersistentTimers == nil
	}
	if len(sample.CellPopulations) == 0 || len(sample.CellPopulations) > MaxWorldPopulationCells {
		return false
	}
	if sample.PersistentTimers != nil &&
		(sample.PositionedTimers != nil || !sample.PersistentTimers.matchesCells(sample.CellPopulations)) {
		return false
	}
	var last foundation.CellID
	spatialRemaining, authorityRemaining := sample.LogicalCount, sample.LogicalCount
	var timersRemaining uint64
	if sample.PositionedTimers != nil {
		if sample.PendingCommands == nil || *sample.PositionedTimers > *sample.PendingCommands {
			return false
		}
		timersRemaining = *sample.PositionedTimers
	}
	for _, cell := range sample.CellPopulations {
		if (cell.PendingTimers == nil) != (sample.PositionedTimers == nil) {
			return false
		}
		if cell.PendingTimers != nil {
			if *cell.PendingTimers > timersRemaining {
				return false
			}
			timersRemaining -= *cell.PendingTimers
		}
		if cell.Cell <= last || !validWorldCellID(cell.Cell) || !validWorldWorkerID(cell.Worker) ||
			cell.SpatialCount > spatialRemaining || cell.AuthorityCount > authorityRemaining {
			return false
		}
		last = cell.Cell
		spatialRemaining -= cell.SpatialCount
		authorityRemaining -= cell.AuthorityCount
	}
	return spatialRemaining == 0 && authorityRemaining == 0 && timersRemaining == 0
}

func (sample WorldPersistentTimerPopulation) matchesCells(populations []WorldCellPopulation) bool {
	if len(sample.Cells) != len(populations) {
		return false
	}
	remaining := sample.Total
	for i, cell := range sample.Cells {
		if cell.Cell != populations[i].Cell || cell.Count > remaining {
			return false
		}
		remaining -= cell.Count
	}
	return remaining == 0
}
