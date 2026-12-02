package world

import (
	"cmp"
	"slices"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
)

// Query returns copied, unique public views from every intersecting Real index.
func (s *Space) Query(region interest.Region) ([]entity.View, error) {
	if !region.Valid() {
		return nil, interest.ErrRegion
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	ids := queryRegionIDs(nil, region, s.queryRealIDs)
	slices.Sort(ids)
	ids = slices.Compact(ids)
	return s.appendReals(make([]entity.View, 0, len(ids)), ids, region), nil
}

func (s *Space) queryRealIDs(ids []foundation.EntityID, bounds foundation.Bounds) []foundation.EntityID {
	if s.single != nil {
		return s.single.real.Query(ids, bounds)
	}
	for _, id := range s.topology.layout.Intersect(nil, bounds) {
		ids = s.cells[id].real.Query(ids, bounds)
	}
	return ids
}

// QueryCell returns spatially indexed Reals and current Ghosts at a Cell.
// A spatially indexed entity takes precedence over its replica. Use Query
// when the requested Region may extend beyond the Cell and its replicas.
func (s *Space) QueryCell(cellID foundation.CellID, region interest.Region) ([]entity.View, error) {
	if !region.Valid() {
		return nil, interest.ErrRegion
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	worker := s.cells[cellID]
	if worker == nil {
		return nil, ErrCell
	}
	ids := queryRegionIDs(nil, region, worker.real.Query)
	views := s.appendReals(make([]entity.View, 0, len(ids)), ids, region)
	if worker.ghosts != nil {
		for _, id := range queryRegionIDs(ids[:0], region, worker.ghosts.Query) {
			if s.config.OwnershipPolicy != nil {
				if placement := s.entities[id]; placement != nil && placement.spatialCell == worker {
					continue
				}
			}
			if replica, ok := worker.ghosts.Get(id); ok && region.Contains(replica.View.Position) {
				views = append(views, replica.View)
			}
		}
	}
	slices.SortFunc(views, func(a, b entity.View) int { return cmp.Compare(a.ID, b.ID) })
	return views, nil
}

// queryRegionIDs uses each disjoint candidate before exact view filtering.
func queryRegionIDs(dst []foundation.EntityID, region interest.Region,
	query func([]foundation.EntityID, foundation.Bounds) []foundation.EntityID,
) []foundation.EntityID {
	if !region.VisitCandidateBounds(func(bounds foundation.Bounds) {
		dst = query(dst, bounds)
	}) {
		return query(dst, region.Bounds())
	}
	return dst
}

func (s *Space) appendReals(views []entity.View, ids []foundation.EntityID, region interest.Region) []entity.View {
	for _, id := range ids {
		record := s.entities[id].record
		if region.Contains(record.Position()) {
			views = append(views, record.View())
		}
	}
	return views
}
