package authority

import (
	"bytes"
	"maps"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

const (
	maxWorkCacheRows  = 8192
	maxWorkCacheBytes = 16 << 20 // Sum of encoded canonical record lengths.
)

// Cache at most one owner's cold state per handle. The revision names the
// completed index snapshot. Every cached row has been read at or after that
// snapshot and might already describe a later modification.
type workCache struct {
	node         foundation.NodeID
	revision     int64
	rows         map[foundation.EntityID]cachedWorkRow
	bytes        int
	trackHot     bool
	markers      int
	hot          []foundation.EntityID
	markerValues []authoritykv.Value
}

type cachedWorkRow struct {
	record Record
	size   int
	marker int64
}

func stableWorkRow(row Record, node foundation.NodeID) bool {
	return !row.Deleted && row.Authority.Node == node && row.State.Velocity == (foundation.Vec2{}) &&
		len(row.Timers) == 0 && row.Migration == nil
}

// No timers, migration records or raw motion provenance are retained. Copy
// component maps and payloads so callers cannot mutate subsequent snapshots.
func (e cachedWorkRow) clone() Record {
	record := e.record
	record.State = copySnapshot(record.State)
	return record
}

func copySnapshot(state entity.Snapshot) entity.Snapshot {
	state.Components = maps.Clone(state.Components)
	for key, component := range state.Components {
		component.Data = bytes.Clone(component.Data)
		state.Components[key] = component
	}
	return state
}

func (c *workCache) remember(id foundation.EntityID, entry cachedWorkRow) bool {
	if len(c.rows) >= maxWorkCacheRows || entry.size > maxWorkCacheBytes-c.bytes {
		return false
	}
	if c.rows == nil {
		c.rows = make(map[foundation.EntityID]cachedWorkRow)
	}
	c.rows[id] = entry
	c.bytes += entry.size
	return true
}

func (w *WorkIndex) publishCache(next *workCache) {
	for {
		old := w.cached.Load()
		if old != nil && old.revision > next.revision {
			return
		}
		if w.cached.CompareAndSwap(old, next) {
			return
		}
	}
}
