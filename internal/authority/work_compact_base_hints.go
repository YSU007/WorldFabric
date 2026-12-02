package authority

import (
	"bytes"
	"context"
	"errors"
	"math"
	"slices"
	"strings"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

const (
	maxCompactBaseHints = 512
	maxCompactBaseBytes = 2 << 20
)

type compactBaseHintReader interface {
	GetManyWithRevisionHints(context.Context, []authoritykv.ExactRevisionHint) (authoritykv.RevisionExactSnapshot, error)
}

// A published work cache holds immutable physical base values. Earlier pages
// and control rows are never retained. Each new sample proves base revisions
// again at the same current snapshot as its pages and controls.
type compactBaseHints struct {
	actor mesh.Identity
	rows  map[string]authoritykv.Value
	bytes int
}

func (w *WorkIndex) compactBaseRead(backend compactBaseHintReader, exact readWorkBatch, minimum int64,
	old, next *compactBaseHints, stats *WorkTickSampleStats, physicalKeys ...string,
) readWorkBatch {
	prefix := w.store.motionPages.basePrefix
	if old != nil && old.actor != next.actor {
		old = nil
	}
	return func(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
		var rows []authoritykv.Value
		var err error
		if old != nil && (len(physicalKeys) == 0 || !slices.ContainsFunc(physicalKeys, func(key string) bool {
			return slices.Contains(keys, key)
		})) {
			rows, err = w.readCompactHints(ctx, backend, keys, minimum, old, stats)
		}
		if err == nil && rows == nil {
			rows, err = exact(ctx, keys)
		}
		if err != nil {
			return nil, err
		}
		next.rememberBases(prefix, rows, old)
		return rows, nil
	}
}

func (c *compactBaseHints) rememberBases(prefix string, rows []authoritykv.Value, previous *compactBaseHints) {
	for _, row := range rows {
		if strings.HasPrefix(row.Key, prefix) && row.Revision > 0 && row.Revision < math.MaxInt64 && row.LeaseID == 0 {
			c.remember(row, previous)
		}
	}
}

func (c *compactBaseHints) remember(row authoritykv.Value, previous *compactBaseHints) {
	size := len(row.Key) + len(row.Data)
	if old := c.rows[row.Key]; old.Key != "" {
		if old.Revision >= row.Revision {
			return
		}
		c.bytes -= len(old.Key) + len(old.Data)
		delete(c.rows, old.Key)
	}
	if len(c.rows) >= maxCompactBaseHints || size > maxCompactBaseBytes-c.bytes {
		return
	}
	if c.rows == nil {
		c.rows = make(map[string]authoritykv.Value)
	}
	if previous != nil && previous.rows[row.Key].Revision == row.Revision {
		row.Data = previous.rows[row.Key].Data
	} else {
		row.Data = bytes.Clone(row.Data)
	}
	c.rows[row.Key] = row
	c.bytes += size
}

func (w *WorkIndex) readCompactHints(ctx context.Context, backend compactBaseHintReader, keys []string, minimum int64,
	old *compactBaseHints, stats *WorkTickSampleStats,
) ([]authoritykv.Value, error) {
	hints, present := compactRevisionHints(keys, old)
	if !present {
		return nil, nil
	}
	stats.CompactBaseHintReads++
	snapshot, err := backend.GetManyWithRevisionHints(ctx, hints)
	if errors.Is(err, authoritykv.ErrClusterChanged) {
		return nil, w.stickyLineage.reject()
	}
	if errors.Is(err, authoritykv.ErrReadLimit) || errors.Is(err, authoritykv.ErrTransactionLimit) {
		stats.CompactBaseHintFallbacks++
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return w.resolveCompactHintRows(snapshot, hints, minimum, old, stats)
}

func compactRevisionHints(keys []string, old *compactBaseHints) ([]authoritykv.ExactRevisionHint, bool) {
	if old != nil {
		for _, key := range keys {
			if old.rows[key].Revision == 0 {
				continue
			}
			hints := make([]authoritykv.ExactRevisionHint, len(keys))
			for i, key := range keys {
				hints[i] = authoritykv.ExactRevisionHint{Key: key, Revision: old.rows[key].Revision}
			}
			return hints, true
		}
	}
	return nil, false
}

func (w *WorkIndex) resolveCompactHintRows(snapshot authoritykv.RevisionExactSnapshot, hints []authoritykv.ExactRevisionHint,
	minimum int64, old *compactBaseHints, stats *WorkTickSampleStats,
) ([]authoritykv.Value, error) {
	if err := w.stickyLineage.check(snapshot.ClusterID); err != nil {
		return nil, err
	}
	if snapshot.Revision <= 0 || snapshot.Revision < minimum ||
		(!snapshot.UsedHints && len(snapshot.Unchanged) != 0) {
		return nil, ErrWorkIndexSchema
	}
	rows := make([]authoritykv.Value, 0, len(hints))
	values, unchanged := snapshot.Rows, snapshot.Unchanged
	for _, hint := range hints {
		switch {
		case len(unchanged) != 0 && unchanged[0].Key == hint.Key:
			if old == nil || hint.Revision <= 0 || hint.Revision != unchanged[0].Revision {
				return nil, ErrWorkIndexSchema
			}
			row := old.rows[hint.Key]
			if row.Revision != hint.Revision || row.Revision > snapshot.Revision {
				return nil, ErrWorkIndexSchema
			}
			rows = append(rows, row)
			unchanged = unchanged[1:]
		case len(values) != 0 && values[0].Key == hint.Key:
			row := values[0]
			if row.Revision <= 0 || row.Revision > snapshot.Revision || (snapshot.UsedHints && row.Revision <= hint.Revision) {
				return nil, ErrWorkIndexSchema
			}
			rows = append(rows, row)
			values = values[1:]
		case snapshot.UsedHints && hint.Revision > 0:
			return nil, ErrWorkIndexSchema
		}
	}
	if len(values)+len(unchanged) != 0 {
		return nil, ErrWorkIndexSchema
	}
	if !snapshot.UsedHints {
		stats.CompactBaseHintFallbacks++
	}
	stats.CompactBaseHintReused += len(snapshot.Unchanged)
	return rows, nil
}
