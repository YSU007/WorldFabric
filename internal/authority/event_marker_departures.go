package authority

import (
	"cmp"
	"slices"
	"sync"
	"sync/atomic"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

// The two prefix operations and the member and topology reads share the
// transaction limit with the optional exact marker probes.
const maxEventMarkerDepartureProbes = authoritykv.MaxReadBatch - 4

type eventMarkerDeparture struct {
	id       foundation.EntityID
	revision int64
}

type eventMarkerDepartures struct {
	mu      sync.Mutex
	pending []eventMarkerDeparture
	ready   atomic.Bool
}

// NoteEventMarkerDeparture suggests an exact marker read after a durable
// handoff. The returned canonical row is only a hint about the next snapshot.
func (w *WorkIndex) NoteEventMarkerDeparture(node foundation.NodeID, record Record) {
	w.noteMarkerDeparture(node, record, w.eventMarkers.Load(), &w.departureHints)
}

// NoteStickyMotionMarkerDeparture hints that a compact sticky handoff may
// have removed its source marker. The next identified delta must prove absence.
func (w *WorkIndex) NoteStickyMotionMarkerDeparture(node foundation.NodeID, record Record) {
	w.noteMarkerDeparture(node, record, w.stickyMarkers.Load(), &w.stickyDepartures)
}

func (w *WorkIndex) noteMarkerDeparture(node foundation.NodeID, record Record, base *eventWorkMarkers, hints *eventMarkerDepartures) {
	move := record.Migration
	if move == nil || (move.Stage != Committed && move.Stage != Forwarding) ||
		move.Source.Node != node || record.Authority.Entity == 0 {
		return
	}
	targets := workTargets(record)
	if slices.Contains(targets.nodes[:], node) {
		return
	}
	if base == nil || base.node != node || base.rows == nil || record.Revision <= base.revision {
		return
	}
	id := record.Authority.Entity
	if _, found := findEventMarker(base.rows, id); !found {
		return
	}
	hints.mu.Lock()
	defer hints.mu.Unlock()
	for i, current := range hints.pending {
		if current.id == id {
			hints.pending[i].revision = max(current.revision, record.Revision)
			return
		}
	}
	if len(hints.pending) < maxEventMarkerDepartureProbes {
		hints.pending = append(hints.pending, eventMarkerDeparture{id: id, revision: record.Revision})
		hints.ready.Store(true)
	}
}

type eventDepartureProbe struct {
	key   string
	index int
}

func (w *WorkIndex) takeMarkerDepartureProbes(base *eventWorkMarkers, hints *eventMarkerDepartures) []eventDepartureProbe {
	if !hints.ready.Load() {
		return nil
	}
	hints.mu.Lock()
	pending := hints.pending
	hints.pending = nil
	hints.ready.Store(false)
	hints.mu.Unlock()

	var probes []eventDepartureProbe
	for _, hint := range pending {
		if hint.revision <= base.revision {
			continue
		}
		if i, found := findEventMarker(base.rows, hint.id); found {
			probes = append(probes, eventDepartureProbe{key: w.store.workKey(base.node, hint.id), index: i})
		}
	}
	return probes
}

func findEventMarker(rows []eventWorkMarker, id foundation.EntityID) (int, bool) {
	return slices.BinarySearchFunc(rows, id, func(row eventWorkMarker, want foundation.EntityID) int {
		return cmp.Compare(row.id, want)
	})
}

func proveEventMarkerDepartures(prefix string, base *eventWorkMarkers, changes []eventWorkMarker,
	snapshot authoritykv.PrefixChangesSnapshot, probes []eventDepartureProbe, controls []string,
) ([]eventWorkMarker, []authoritykv.Value, int, error) {
	positions := make(map[string]int, len(probes))
	for i, probe := range probes {
		positions[probe.key] = i
	}
	exact := make([]authoritykv.Value, 0, len(controls))
	present := make([]int64, len(probes))
	for _, value := range snapshot.Exact {
		if value.Revision <= 0 || value.Revision > snapshot.Revision {
			return nil, nil, 0, ErrWorkIndexSchema
		}
		if slices.Contains(controls, value.Key) {
			if slices.ContainsFunc(exact, func(row authoritykv.Value) bool { return row.Key == value.Key }) {
				return nil, nil, 0, ErrWorkIndexSchema
			}
			exact = append(exact, value)
			continue
		}
		i, requested := positions[value.Key]
		marker, valid := decodeWorkMarker(prefix, value, snapshot.Revision)
		if !requested || !valid || present[i] != 0 || marker.id != base.rows[probes[i].index].id {
			return nil, nil, 0, ErrWorkIndexSchema
		}
		present[i] = marker.revision
	}
	var absent []int
	for i, probe := range probes {
		old := base.rows[probe.index]
		j, changed := findEventMarker(changes, old.id)
		if present[i] == 0 {
			if changed {
				return nil, nil, 0, ErrWorkIndexSchema
			}
			absent = append(absent, probe.index)
			continue
		}
		expected := old.revision
		if changed {
			expected = changes[j].revision
		}
		if present[i] != expected {
			return nil, nil, 0, ErrWorkIndexSchema
		}
	}
	if len(absent) == 0 {
		return base.rows, exact, 0, nil
	}
	slices.Sort(absent)
	kept := make([]eventWorkMarker, 0, len(base.rows)-len(absent))
	start := 0
	for _, i := range absent {
		kept = append(kept, base.rows[start:i]...)
		start = i + 1
	}
	kept = append(kept, base.rows[start:]...)
	return kept, exact, len(absent), nil
}
