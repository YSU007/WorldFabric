package world

import (
	"errors"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/internal/runtimeevents"
)

var ErrObserverClosed = errors.New("observation cursor is closed")

// Observer is a local replication cursor bound to one space or cell. Calls to
// Pull, Resync and Close must be serialized by its owner, which must close the
// cursor when it is no longer in use.
type Observer struct {
	space               *Space
	cell                foundation.CellID
	tracker             interest.Tracker
	id                  uint64
	debugTarget         foundation.EntityID
	observationRevision uint64
	closed              *atomic.Bool
}

func (s *Space) NewObserver() *Observer {
	o := &Observer{space: s}
	o.open()
	return o
}

// NewCellObserver reads the cell's spatially indexed Reals and Ghosts. If that
// cell is removed, the observer continues against the full Space.
func (s *Space) NewCellObserver(cellID foundation.CellID) (*Observer, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.cells[cellID] == nil {
		return nil, ErrCell
	}
	o := &Observer{space: s, cell: cellID}
	o.open()
	return o, nil
}

func (o *Observer) Pull(region interest.Region, visible interest.Visibility) (interest.Frame, error) {
	return o.observe(region, visible, false)
}

func (o *Observer) Resync(region interest.Region, visible interest.Visibility) (interest.Frame, error) {
	return o.observe(region, visible, true)
}

func (o *Observer) observe(region interest.Region, visible interest.Visibility, reset bool) (interest.Frame, error) {
	if o.closed != nil && o.closed.Load() {
		return interest.Frame{}, ErrObserverClosed
	}
	if !region.Valid() {
		return interest.Frame{}, interest.ErrRegion
	}
	if visible == nil {
		frame := o.tracker.Diff(nil, reset)
		o.recordFrame(frame, "")
		return frame, nil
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
	frame := o.tracker.Diff(authorized, reset)
	o.recordFrame(frame, "")
	return frame, nil
}

func (o *Observer) open() {
	o.closed = new(atomic.Bool)
	o.space.openObservers.Add(1)
	if o.id == 0 {
		o.id = o.space.nextObserver.Add(1)
	}
	if o.space.lifecycle != nil {
		o.recordLifecycle(runtimeevents.ObserverCreated)
	}
}

// Close releases tracking state and prevents reuse of this observation cursor.
func (o *Observer) Close() {
	if o.closed == nil || !o.closed.CompareAndSwap(false, true) {
		return
	}
	o.tracker = interest.Tracker{}
	o.space.openObservers.Add(-1)
	o.recordLifecycle(runtimeevents.ObserverClosed)
}

func (o *Observer) recordLifecycle(kind string) {
	if o.space.lifecycle != nil {
		o.space.lifecycle.events.Publish(runtimeevents.Event{Type: kind, At: time.Now().UTC(), Cell: o.cell, ObserverID: o.id,
			ObserverEntity: o.debugTarget, ObservationRevision: o.observationRevision})
	}
}

func (o *Observer) recordFrame(frame interest.Frame, operationID string) {
	logger := o.space.lifecycle
	if logger == nil || (!frame.Reset && len(frame.Changes) == 0) {
		return
	}
	if frame.Reset {
		o.recordLifecycle(runtimeevents.ObserverResynced)
	}
	at := time.Now().UTC()
	for _, change := range frame.Changes {
		var kind string
		switch change.Kind {
		case interest.Enter:
			kind = runtimeevents.AOIEntered
		case interest.Leave:
			kind = runtimeevents.AOILeft
		default:
			continue
		}
		logger.events.Publish(runtimeevents.Event{Type: kind, At: at, Entity: change.ID,
			Cell: o.cell, ObserverID: o.id, ObserverEntity: o.debugTarget, ObservationRevision: o.observationRevision, ObserverReset: frame.Reset, ViewVersion: change.Version,
			ObserverOperationID: operationID,
		})
	}
}
