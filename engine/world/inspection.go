package world

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/internal/ctxlock"
)

var (
	ErrInspectionQuery = errors.New("invalid inspection query")
	ErrInspectionIndex = errors.New("spatial index does not support bounded inspection")
)

const (
	maxInspectionCells    = 512
	maxInspectionWork     = 8192
	MaxInspectionPage     = 512
	MaxInspectionViewport = 1024
	MaxWideViewport       = 10_000
	maxWideInspectionWork = 32_768
)

// SpaceIDs returns the immutable roster of spaces in this World.
func (w *World) SpaceIDs() []foundation.SpaceID {
	ids := make([]foundation.SpaceID, 0, len(w.spaces))
	for id := range w.spaces {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

type SpaceInspection struct {
	Topology
	Mode         simulation.Mode
	ChunkSize    float64
	TickInterval time.Duration
	Ghosts       bool
	BoundedQuery bool
}

func (s *Space) InspectSpace() (SpaceInspection, error) {
	return s.InspectSpaceContext(context.Background())
}

func (s *Space) InspectSpaceContext(ctx context.Context) (SpaceInspection, error) {
	if err := ctxlock.RLock(ctx, &s.mu); err != nil {
		return SpaceInspection{}, err
	}
	defer s.mu.RUnlock()
	if len(s.cells) > maxInspectionCells {
		return SpaceInspection{}, spatial.ErrQueryBudget
	}
	bounded := true
	for _, c := range s.cells {
		if _, ok := c.real.(spatial.BoundedIndex); !ok {
			bounded = false
			break
		}
	}
	return SpaceInspection{
		Topology: s.topology.snapshot(s.config.Bounds), Mode: s.config.Mode,
		ChunkSize: s.config.ChunkSize, TickInterval: s.config.TickInterval,
		Ghosts: s.config.GhostMargin > 0 || s.ghostInterest != nil, BoundedQuery: bounded,
	}, nil
}

type EntityInspection struct {
	ID          foundation.EntityID
	Kind        string
	Position    foundation.Vec2
	Velocity    foundation.Vec2
	Version     foundation.Version
	ViewVersion foundation.Version
	SpatialCell foundation.CellID
	Authority   Authority
}

func inspectPlacement(id foundation.EntityID, p *placement) EntityInspection {
	return EntityInspection{
		ID: id, Kind: p.record.Kind(), Position: p.record.Position(), Velocity: p.record.Velocity(),
		Version: p.record.Version(), ViewVersion: p.record.ViewVersion(),
		SpatialCell: p.spatialCell.id, Authority: p.authority(),
	}
}

type ScheduledInspection struct {
	ID    simulation.EventID
	At    foundation.SimTime
	Group string
}

type EntityDetail struct {
	EntityInspection
	Components        map[string][]byte
	ComponentsOmitted bool
	Ghosts            []GhostInspection
	GhostsOmitted     bool
	Scheduled         []ScheduledInspection
	ScheduledOmitted  bool
}

type GhostInspection struct {
	Cell        foundation.CellID
	Authority   Authority
	ViewVersion foundation.Version
}

// InspectEntity captures placement and public detail under one read lock.
func (s *Space) InspectEntity(ctx context.Context, id foundation.EntityID) (EntityDetail, error) {
	if err := ctxlock.RLock(ctx, &s.mu); err != nil {
		return EntityDetail{}, err
	}
	defer s.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return EntityDetail{}, err
	}
	p := s.entities[id]
	if p == nil {
		return EntityDetail{}, entity.ErrNotFound
	}
	components, omitted := p.record.InspectPublicComponents(128, 256<<10)
	out := EntityDetail{EntityInspection: inspectPlacement(id, p), Components: components, ComponentsOmitted: omitted}
	out.GhostsOmitted = len(p.haunts) > maxInspectionCells
	out.Ghosts = make([]GhostInspection, 0, min(len(p.haunts), maxInspectionCells))
	for _, idCell := range p.haunts[:min(len(p.haunts), maxInspectionCells)] {
		replica, ok := s.cells[idCell].ghosts.Metadata(id)
		if ok {
			out.Ghosts = append(out.Ghosts, GhostInspection{
				Cell: idCell, Authority: Authority{Cell: replica.Owner, Epoch: replica.Epoch},
				ViewVersion: replica.View.Version,
			})
		}
	}
	const maxTimers = 128
	groups := s.timerGroups[id]
	out.Scheduled = make([]ScheduledInspection, 0, min(len(groups), maxTimers))
	for group, ids := range groups {
		for timerID := range ids {
			if len(out.Scheduled) == maxTimers {
				out.ScheduledOmitted = true
				break
			}
			if event, ok := s.events.Get(timerID); ok {
				out.Scheduled = append(out.Scheduled, ScheduledInspection{ID: timerID, At: event.At, Group: group})
			}
		}
		if out.ScheduledOmitted {
			break
		}
	}
	slices.SortFunc(out.Scheduled, func(a, b ScheduledInspection) int {
		return cmp.Or(cmp.Compare(a.At, b.At), cmp.Compare(a.ID, b.ID))
	})
	return out, nil
}

type EntitySelection struct {
	Bounds        foundation.Bounds
	Kind          string
	Cell          foundation.CellID
	AuthorityCell foundation.CellID
	After         foundation.EntityID
	Limit         int
}

type EntityPage struct {
	Entities        []EntityInspection
	Next            foundation.EntityID
	TopologyVersion uint64
	Tick            foundation.TickID
	Now             foundation.SimTime
	TotalEntities   int
	SampledAt       time.Time
}

// InspectEntities reads a live page ordered by Entity ID. The page represents
// one capture and is consistent with its tick and topology version. Across
// pages, entities can move into and out of the selection.
func (s *Space) InspectEntities(ctx context.Context, q EntitySelection) (EntityPage, error) {
	return s.inspectEntities(ctx, q, MaxInspectionPage, maxInspectionWork)
}

// InspectViewport captures a larger bounded projection at one Tick. Next
// indicates truncation. The viewport has no pagination cursor.
func (s *Space) InspectViewport(ctx context.Context, q EntitySelection) (EntityPage, error) {
	if q.After != 0 {
		return EntityPage{}, ErrInspectionQuery
	}
	return s.inspectEntities(ctx, q, MaxInspectionViewport, maxInspectionWork)
}

// InspectWideViewport captures one bounded snapshot of a large region. It
// uses a separate work allowance from default queries and shares their
// consistency contract. It does not hold the lock during serialization.
func (s *Space) InspectWideViewport(ctx context.Context, q EntitySelection) (EntityPage, error) {
	if q.After != 0 {
		return EntityPage{}, ErrInspectionQuery
	}
	return s.inspectEntities(ctx, q, MaxWideViewport, maxWideInspectionWork)
}

func (s *Space) inspectEntities(ctx context.Context, q EntitySelection, limit, budget int) (EntityPage, error) {
	if !q.Bounds.Valid() || q.Limit < 1 || q.Limit > limit || len(q.Kind) > 128 {
		return EntityPage{}, ErrInspectionQuery
	}
	if err := ctxlock.RLock(ctx, &s.mu); err != nil {
		return EntityPage{}, err
	}
	defer s.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return EntityPage{}, err
	}
	if len(s.cells) > maxInspectionCells {
		return EntityPage{}, spatial.ErrQueryBudget
	}

	ids := make([]foundation.EntityID, 0, q.Limit)
	visit := func(id foundation.EntityID) {
		if id <= q.After {
			return
		}
		p := s.entities[id]
		if q.Kind != "" && p.record.Kind() != q.Kind || q.AuthorityCell != "" && p.owner != q.AuthorityCell {
			return
		}
		ids = append(ids, id)
	}
	for _, id := range s.topology.layout.Intersect(nil, q.Bounds) {
		if q.Cell != "" && q.Cell != id {
			continue
		}
		index, ok := s.cells[id].real.(spatial.BoundedIndex)
		if !ok {
			return EntityPage{}, ErrInspectionIndex
		}
		if err := index.VisitBounds(ctx, q.Bounds, &budget, visit); err != nil {
			return EntityPage{}, err
		}
	}
	slices.Sort(ids)
	out := EntityPage{
		Entities:        make([]EntityInspection, 0, min(len(ids), q.Limit)),
		TopologyVersion: s.topology.version, Tick: s.tick, Now: s.now,
		TotalEntities: len(s.entities), SampledAt: time.Now().UTC(),
	}
	if len(ids) > q.Limit {
		out.Next = ids[q.Limit-1]
		ids = ids[:q.Limit]
	}
	for _, id := range ids {
		out.Entities = append(out.Entities, inspectPlacement(id, s.entities[id]))
	}
	return out, nil
}

type SpaceDiagnostics struct {
	Tick               foundation.TickID
	SimTime            foundation.SimTime
	EntityCount        int
	TimerCount         int
	GhostCount         int
	OpenObservers      int64
	DebugObservers     DebugObserverDiagnostics
	ActiveSpatialTiles int
	TileMaintenance    SpatialTileMaintenance
	SampledAt          time.Time
}

func (s *Space) InspectDiagnostics() (SpaceDiagnostics, error) {
	return s.InspectDiagnosticsContext(context.Background())
}

func (s *Space) InspectDiagnosticsContext(ctx context.Context) (SpaceDiagnostics, error) {
	if err := ctxlock.RLock(ctx, &s.mu); err != nil {
		return SpaceDiagnostics{}, err
	}
	defer s.mu.RUnlock()
	if len(s.cells) > maxInspectionCells {
		return SpaceDiagnostics{}, spatial.ErrQueryBudget
	}
	out := SpaceDiagnostics{
		Tick: s.tick, SimTime: s.now, EntityCount: len(s.entities),
		TimerCount: s.events.Len(), OpenObservers: s.openObservers.Load(), SampledAt: time.Now().UTC(),
		DebugObservers: DebugObserverDiagnostics{Open: s.debugMetrics.open.Load(),
			ConfigurationUpdates: s.debugMetrics.updates.Load(), ConfigurationRejections: s.debugMetrics.rejects.Load()},
	}
	if s.tiles != nil {
		out.ActiveSpatialTiles = s.tiles.ActiveTiles()
		out.TileMaintenance = s.tileMaintenance
	}
	for _, c := range s.cells {
		if c.ghosts != nil {
			out.GhostCount += c.ghosts.Len()
		}
	}
	return out, nil
}
