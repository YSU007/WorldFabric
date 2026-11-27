package world

import (
	"distributed_world_engine/engine/interest"
)

// Observer is a local replication cursor bound to one space. Calls to Pull and
// Resync must be serialized by its owner.
type Observer struct {
	space   *Space
	tracker interest.Tracker
}

func (s *Space) NewObserver() *Observer {
	return &Observer{space: s}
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
	views, err := o.space.Query(region)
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
