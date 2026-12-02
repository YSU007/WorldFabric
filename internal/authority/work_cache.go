package authority

import (
	"bytes"
	"maps"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

const (
	maxWorkCacheRows     = 8192
	baseWorkCacheBytes   = 16 << 20
	workCacheBytesPerRow = 512
)

// Cache at most one owner's reusable state per handle. The revision names the
// completed index snapshot. Every cached row has been read at or after that
// snapshot and might already describe a later modification.
type workCache struct {
	node              foundation.NodeID
	incarnation       string
	revision          int64
	clusterID         uint64 // Zero for an older, untagged sampling path.
	rows              map[foundation.EntityID]cachedWorkRow
	shards            *coldWorkShards
	rowsShared        bool
	bytes             int
	rowLimit          int
	timerRows         int
	settledRows       int
	trackHot          bool
	timerProofs       bool
	settledProofs     bool
	markers           int
	hot               []foundation.EntityID
	compactBases      *compactBaseHints
	compactGuardBases *compactGuardBases
	coldAck           *stampedColdAck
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

// Snapshot callers cannot mutate cached state, timers, or terminal handoffs.
func (e cachedWorkRow) clone() Record {
	if len(e.record.Timers) != 0 || e.record.Migration != nil {
		return copyMotionRecord(e.record)
	}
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

// stationaryTimerWorkRow admits only canonical owner rows with no motion or
// unfinished handoff. Terminal migrations can remain in storage after activation.
func stationaryTimerWorkRow(row Record, node foundation.NodeID) bool {
	if row.Deleted || row.Authority.Node != node || len(row.Timers) == 0 ||
		row.State.Velocity != (foundation.Vec2{}) {
		return false
	}
	if row.Migration == nil {
		return true
	}
	return settledWorkStage(row.Migration.Stage)
}

func settledStationaryWorkRow(row Record, node foundation.NodeID) bool {
	return !row.Deleted && row.Authority.Node == node && len(row.Timers) == 0 &&
		row.State.Velocity == (foundation.Vec2{}) && row.Migration != nil &&
		settledWorkStage(row.Migration.Stage)
}

func settledWorkStage(stage Stage) bool {
	switch stage {
	case Committed, Forwarding, Aborted:
		return true
	default:
		return false
	}
}

// Every canonical writer in this binary follows the V4 marker contract,
// including administrative paths that do not open a Worker WorkIndex.
func refreshWorkRow(row Record) bool {
	return !row.Deleted && row.State.Velocity == (foundation.Vec2{}) &&
		(row.Migration == nil || settledWorkStage(row.Migration.Stage))
}

// Both caches may have active readers, including a WorkSnapshot projecting a
// cold row. Keep the map immutable until the new sample needs to admit a row.
func (c *workCache) shareRows(previous *workCache) {
	c.rows, c.bytes = previous.rows, previous.bytes
	c.timerRows, c.settledRows = previous.timerRows, previous.settledRows
	c.rowsShared = true
}

func (c *workCache) remember(id foundation.EntityID, entry cachedWorkRow) bool {
	rowLimit := c.rowLimit
	if rowLimit == 0 {
		rowLimit = maxWorkCacheRows
	}
	// Count encoded canonical records independently of decoded heap usage.
	byteLimit := max(baseWorkCacheBytes, rowLimit*workCacheBytesPerRow)
	if c.rowCount() >= rowLimit || entry.size > byteLimit-c.bytes {
		return false
	}
	if c.shards != nil {
		c.shards.add(id, entry)
	} else {
		if c.rows == nil {
			c.rows = make(map[foundation.EntityID]cachedWorkRow)
		} else if c.rowsShared {
			c.rows = maps.Clone(c.rows)
			c.rowsShared = false
		}
		c.rows[id] = entry
	}
	c.account(entry)
	return true
}

func (c *workCache) account(entry cachedWorkRow) {
	c.bytes += entry.size
	if len(entry.record.Timers) != 0 {
		c.timerRows++
	} else if entry.record.Migration != nil {
		c.settledRows++
	}
}

func (c *workCache) row(id foundation.EntityID) (cachedWorkRow, bool) {
	if c.shards != nil {
		return c.shards.row(id)
	}
	entry, found := c.rows[id]
	return entry, found
}

func (c *workCache) rowCount() int {
	if c.shards != nil {
		return c.shards.count
	}
	return len(c.rows)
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
