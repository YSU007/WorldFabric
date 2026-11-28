package world

import (
	"errors"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
)

// Observer is a local replication cursor bound to one space or cell. Calls to
// Pull and Resync must be serialized by its owner.
type Observer struct {
	space   *Space
	cell    foundation.CellID
	tracker interest.Tracker
}

func (s *Space) NewObserver() *Observer {
	return &Observer{space: s}
}

// NewCellObserver reads the cell's spatially indexed Reals and Ghosts. If that
// cell is removed, the observer continues against the full Space.
func (s *Space) NewCellObserver(cellID foundation.CellID) (*Observer, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.cells[cellID] == nil {
		return nil, ErrCell
	}
	return &Observer{space: s, cell: cellID}, nil
}

func (o *Observer) Pull(region interest.Region, visible interest.Visibility) (interest.Frame, error) {
	return o.observe(region, visible, false)
}

func (o *Observer) Resync(region interest.Region, visible interest.Visibility) (interest.Frame, error) {
	return o.observe(region, visible, true)
}

func (o *Observer) observe(region interest.Region, visible interest.Visibility, reset bool) (interest.Frame, error) {
	if !region.Valid() {
		return interest.Frame{}, interest.ErrRegion
	}
	if visible == nil {
		return o.tracker.Diff(nil, reset), nil
	}
	var views []entity.View
	var err error
	if o.cell == "" {
		views, err = o.space.Query(region)
	} else {
		views, err = o.space.QueryCell(o.cell, region)
		if errors.Is(err, ErrCell) {
			o.cell = ""
			views, err = o.space.Query(region)
		}
	}
	if err != nil {
		return interest.Frame{}, err
	}
	authorized := views[:0]
	for _, view := range views {
		if visible(view) {
			authorized = append(authorized, view)
		}
	}
	return o.tracker.Diff(authorized, reset), nil
}
