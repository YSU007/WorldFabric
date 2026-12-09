package world

import (
	"context"
	"slices"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/internal/ctxlock"
)

const (
	MaxSpatialTileDepth = spatial.MaxTileDepth
	MaxSpatialTilePage  = spatial.MaxTilePage
)

var (
	ErrSpatialTilesDisabled = spatial.ErrTilesDisabled
	ErrSpatialTileRange     = spatial.ErrTileRange
	ErrSpatialTileBudget    = spatial.ErrTileBudget
	ErrSpatialTileKind      = spatial.ErrTileKind
)

type SpatialTileRange = spatial.TileRange
type SpatialTile = spatial.Tile

type SpatialTileKindCount struct {
	Kind     string
	Entities uint64
}

type SpatialTileKindCounts struct {
	Kinds []SpatialTileKindCount
	Other uint64
}

// SpatialTileMaintenance contains cumulative measurements for synchronous
// index mutation groups. A move may update the primary, kind and mover indexes.
type SpatialTileMaintenance struct {
	Operations uint64
	ElapsedNS  uint64
}

func (s *Space) SpatialTileTimingEnabled() bool { return s.config.SpatialTileTiming }

func (s *Space) beginTileMaintenance() time.Time {
	if s.config.SpatialTileTiming {
		return time.Now()
	}
	return time.Time{}
}

func (s *Space) recordTileMaintenanceLocked(start time.Time) {
	if !start.IsZero() {
		s.tileMaintenance.Operations++
		s.tileMaintenance.ElapsedNS += uint64(time.Since(start).Nanoseconds())
	}
}

type SpatialTileSnapshot struct {
	spatial.TilePage
	TopologyVersion uint64
	SampledAt       time.Time
	KindCounts      *SpatialTileKindCounts
}

// SpatialTileDepth returns the configured maximum level. Zero means disabled.
func (s *Space) SpatialTileDepth() uint8 { return s.config.SpatialTileDepth }

func (s *Space) SpatialTileKinds() []string { return slices.Clone(s.config.SpatialTileKinds) }

func (s *Space) SpatialTileMoversEnabled() bool { return s.moverTiles != nil }

func (s *Space) SpatialTilePlanMoversEnabled() bool { return s.planMoverTiles != nil }

// InspectSpatialPlanMoverTiles counts live targets with a queued position
// command. Multiple commands for the same entity contribute one count.
func (s *Space) InspectSpatialPlanMoverTiles(ctx context.Context, q SpatialTileRange) (SpatialTileSnapshot, error) {
	return s.inspectSpatialTiles(ctx, q, s.planMoverTiles, false)
}

func (s *Space) addPlannedMoveLocked(command entity.Command) {
	if s.planMoverTiles == nil || !command.Moves() {
		return
	}
	p := s.entities[command.Target]
	if p == nil {
		return
	}
	if s.plannedMoves == nil {
		s.plannedMoves = make(map[foundation.EntityID]uint64)
	}
	if s.plannedMoves[command.Target] == 0 {
		start := s.beginTileMaintenance()
		s.planMoverTiles.Add(p.spatialTile)
		s.recordTileMaintenanceLocked(start)
	}
	s.plannedMoves[command.Target]++
}

func (s *Space) removePlannedMoveLocked(command entity.Command) {
	if s.planMoverTiles == nil || !command.Moves() {
		return
	}
	p := s.entities[command.Target]
	if p == nil {
		return
	}
	if s.plannedMoves[command.Target] > 1 {
		s.plannedMoves[command.Target]--
		return
	}
	start := s.beginTileMaintenance()
	s.planMoverTiles.Remove(p.spatialTile)
	delete(s.plannedMoves, command.Target)
	s.recordTileMaintenanceLocked(start)
}

// InspectSpatialMoverTiles samples fixed-tick velocity membership. It counts
// scheduled logical entities even when motion is constrained at a boundary.
func (s *Space) InspectSpatialMoverTiles(ctx context.Context, q SpatialTileRange) (SpatialTileSnapshot, error) {
	return s.inspectSpatialTiles(ctx, q, s.moverTiles, false)
}

// InspectSpatialTiles captures exact logical entity counts atomically with the
// Space topology. Ghost and Observer state is independent.
func (s *Space) InspectSpatialTiles(ctx context.Context, q SpatialTileRange) (SpatialTileSnapshot, error) {
	return s.InspectSpatialTileKind(ctx, q, "")
}

// InspectSpatialTileKind reads an explicitly configured exact category. The
// empty category reads all logical entities.
func (s *Space) InspectSpatialTileKind(ctx context.Context, q SpatialTileRange, kind string) (SpatialTileSnapshot, error) {
	index := s.tiles
	if kind != "" && index != nil {
		index = s.tilesByKind[kind]
		if index == nil {
			return SpatialTileSnapshot{}, ErrSpatialTileKind
		}
	}
	return s.inspectSpatialTiles(ctx, q, index, false)
}

// InspectSpatialTileKinds returns a bounded window and its exact kind counts
// from the same Space revision. Other counts entities outside configured kinds.
func (s *Space) InspectSpatialTileKinds(ctx context.Context, q SpatialTileRange) (SpatialTileSnapshot, error) {
	if len(s.config.SpatialTileKinds) == 0 {
		return SpatialTileSnapshot{}, ErrSpatialTileKind
	}
	return s.inspectSpatialTiles(ctx, q, s.tiles, true)
}

func (s *Space) inspectSpatialTiles(ctx context.Context, q SpatialTileRange, index *spatial.TileIndex, groupKinds bool) (SpatialTileSnapshot, error) {
	if index == nil {
		return SpatialTileSnapshot{}, ErrSpatialTilesDisabled
	}
	if err := q.Validate(s.config.SpatialTileDepth); err != nil {
		return SpatialTileSnapshot{}, err
	}
	if err := ctxlock.RLock(ctx, &s.mu); err != nil {
		return SpatialTileSnapshot{}, err
	}
	out := SpatialTileSnapshot{TilePage: index.Observe(q), TopologyVersion: uint64(s.topology.version), SampledAt: time.Now().UTC()}
	if groupKinds {
		group := &SpatialTileKindCounts{Kinds: make([]SpatialTileKindCount, 0, len(s.config.SpatialTileKinds))}
		for _, tile := range out.Tiles {
			group.Other += tile.Entities
		}
		for _, kind := range s.config.SpatialTileKinds {
			n := s.tilesByKind[kind].CountRange(q)
			group.Kinds = append(group.Kinds, SpatialTileKindCount{Kind: kind, Entities: n})
			group.Other -= n
		}
		out.KindCounts = group
	}
	s.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return SpatialTileSnapshot{}, err
	}
	return out, nil
}
