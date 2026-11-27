package authority

import (
	"bytes"
	"context"
	"strings"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type revisionHintReader interface {
	ListWithRevisionHints(context.Context, string, int, []authoritykv.ExactRevisionHint) (authoritykv.RevisionExactSnapshot, error)
}

// One acknowledged batch, scoped to its WorkIndex and member incarnation.
// The map and encoded canonical rows are immutable after publication.
type motionHintBatch struct {
	actor    mesh.Identity
	revision int64
	rows     map[string]authoritykv.Value
}

func (w *WorkIndex) readRevisionHints(ctx context.Context, topology *WorkTickTopology, prefix string,
	request []string, stats *WorkTickSampleStats,
) ([]authoritykv.Value, []authoritykv.Value, map[string]struct{}, int64, error) {
	if topology.hinted == nil {
		return nil, nil, nil, 0, nil
	}
	backend, supported := w.store.kv.(revisionHintReader)
	cache := w.motionHints.Load()
	if !supported || cache == nil || cache.actor != topology.actor {
		return nil, nil, nil, 0, nil
	}
	hints := make([]authoritykv.ExactRevisionHint, len(request))
	for i, key := range request {
		hints[i] = authoritykv.ExactRevisionHint{Key: key, Revision: cache.rows[key].Revision}
		if hints[i].Revision != 0 {
			stats.RevisionHintCandidates++
		}
	}
	if stats.RevisionHintCandidates == 0 {
		return nil, nil, nil, 0, nil
	}
	stats.RevisionHintAttempted = true
	snapshot, err := backend.ListWithRevisionHints(ctx, prefix, workTickMarkerPage, hints)
	if err != nil {
		return nil, nil, nil, 0, err
	}
	if snapshot.Revision < cache.revision || (!snapshot.UsedHints && len(snapshot.Unchanged) != 0) ||
		len(snapshot.Unchanged) > stats.RevisionHintCandidates {
		return nil, nil, nil, 0, ErrWorkIndexSchema
	}
	stats.RevisionHintFallback = !snapshot.UsedHints
	reused := make(map[string]struct{}, len(snapshot.Unchanged))
	for _, match := range snapshot.Unchanged {
		row, found := cache.rows[match.Key]
		if !found || row.Revision != match.Revision {
			return nil, nil, nil, 0, ErrWorkIndexSchema
		}
		snapshot.Rows = append(snapshot.Rows, row)
		reused[row.Key] = struct{}{}
	}
	// The fused reader still requires current marker membership and checks
	// that every supplied row was requested and has a distinct key.
	return snapshot.Prefix, snapshot.Rows, reused, snapshot.Revision, nil
}

func (w *MotionWriter) forgetMotionHint(previous *motionHintBatch) {
	if previous != nil && previous.actor == memberIdentity(w.member) {
		w.hinted.motionHints.CompareAndSwap(previous, nil)
	}
}

func (w *MotionWriter) rememberMotionHint(revision int64, writes []authoritykv.Write, count int) {
	batch := &motionHintBatch{actor: memberIdentity(w.member), revision: revision, rows: make(map[string]authoritykv.Value, count)}
	prefix := w.store.prefix + "records/"
	for _, write := range writes {
		if strings.HasPrefix(write.Key, prefix) {
			batch.rows[write.Key] = authoritykv.Value{Key: write.Key, Data: bytes.Clone(write.Data), Revision: revision}
		}
	}
	for current := w.hinted.motionHints.Load(); ; current = w.hinted.motionHints.Load() {
		if current != nil && current.revision >= revision {
			return
		}
		if w.hinted.motionHints.CompareAndSwap(current, batch) {
			return
		}
	}
}
