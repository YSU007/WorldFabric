package authority

import (
	"bytes"
	"context"
	"strings"
	"sync"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type revisionHintReader interface {
	ListWithRevisionHints(context.Context, string, int, []authoritykv.ExactRevisionHint) (authoritykv.RevisionExactSnapshot, error)
}

// Acknowledged canonical rows scoped to one WorkIndex and member incarnation.
// A nonzero tickFloor identifies an admitted tick, even with no reusable rows.
// The map and encoded rows are immutable after publication.
type motionHintBatch struct {
	actor          mesh.Identity
	revision       int64
	rows           map[string]authoritykv.Value
	tickFloor      int64
	memberRevision int64
}

const maxTickMotionHintBytes = 2 * maxMotionBytes

type motionHintCollection struct {
	mu       sync.Mutex
	limit    int
	bytes    int
	revision int64
	rows     map[string]authoritykv.Value
	closed   bool
}

// BeginTickHintCollection opts this writer into collecting acknowledged rows
// across batches. Call once before starting any batch and call the returned
// function after all batches finish, while still holding the motion barrier.
// A nil return means the writer could not admit a collection.
func (w *MotionWriter) BeginTickHintCollection() func() {
	if w == nil || w.hinted == nil || w.hintFloor <= 0 || w.memberCheck.Revision <= 0 || w.hintCollection != nil {
		return nil
	}
	backend, scoped := w.store.kv.(authoritykv.PrefixExactStore)
	_, revisioned := w.store.kv.(authoritykv.RevisionStore)
	_, hinted := w.store.kv.(revisionHintReader)
	if !scoped || !revisioned || !hinted {
		return nil
	}
	token := &motionHintBatch{
		actor: memberIdentity(w.member), tickFloor: w.hintFloor, memberRevision: w.memberCheck.Revision,
	}
	cache := &w.hinted.motionHints
	for current := cache.Load(); ; current = cache.Load() {
		if current != nil && !token.canReplace(current) {
			// A rejected writer still applies authoritative changes normally,
			// but has no right to publish hints for this tick.
			w.hintCollection = &motionHintCollection{closed: true}
			return nil
		}
		if cache.CompareAndSwap(current, token) {
			break
		}
	}
	collection := &motionHintCollection{limit: fusedWorkHotLimit(backend)}
	w.hintCollection = collection
	return func() {
		collection.mu.Lock()
		defer collection.mu.Unlock()
		if collection.closed {
			return
		}
		collection.closed = true
		if len(collection.rows) != 0 {
			hints := *token
			hints.rows, hints.revision = collection.rows, collection.revision
			cache.CompareAndSwap(token, &hints)
			collection.rows = nil
		}
	}
}

func (b *motionHintBatch) canReplace(current *motionHintBatch) bool {
	if b.tickFloor < max(current.tickFloor, current.revision) {
		return false
	}
	if b.actor == current.actor {
		return b.memberRevision >= current.memberRevision
	}
	// Incarnations of one node are ordered by the same durable member key.
	return b.tickFloor > current.tickFloor &&
		(b.actor.Node != current.actor.Node || b.memberRevision > current.memberRevision)
}

func (c *motionHintCollection) remember(revision int64, writes []authoritykv.Write, prefix string, count int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	if c.rows == nil {
		c.rows = make(map[string]authoritykv.Value, min(count, c.limit))
	}
	for _, write := range writes {
		if !strings.HasPrefix(write.Key, prefix) {
			continue
		}
		_, duplicate := c.rows[write.Key]
		if duplicate || len(c.rows) >= c.limit || len(write.Data) > maxTickMotionHintBytes-c.bytes {
			// Keep the empty admission token on any overflow; callback
			// order must not decide which subset survives.
			c.rows = nil
			c.closed = true
			return
		}
		c.rows[write.Key] = authoritykv.Value{Key: write.Key, Data: bytes.Clone(write.Data), Revision: revision}
		c.bytes += len(write.Data)
	}
	c.revision = max(c.revision, revision)
}

func (w *WorkIndex) readRevisionHints(ctx context.Context, topology *WorkTickTopology, prefix string,
	request []string, stats *WorkTickSampleStats,
) ([]authoritykv.Value, []authoritykv.Value, map[string]struct{}, int64, error) {
	if topology.hinted == nil {
		return nil, nil, nil, 0, nil
	}
	backend, supported := w.store.kv.(revisionHintReader)
	cache := w.motionHints.Load()
	if !supported || cache == nil || len(cache.rows) == 0 || cache.actor != topology.actor {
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
	if previous != nil && previous.tickFloor == 0 && previous.actor == memberIdentity(w.member) {
		w.hinted.motionHints.CompareAndSwap(previous, nil)
	}
}

func (w *MotionWriter) rememberMotionHint(revision int64, writes []authoritykv.Write, count int) {
	prefix := w.store.prefix + "records/"
	if w.hintCollection != nil {
		w.hintCollection.remember(revision, writes, prefix, count)
		return
	}
	batch := &motionHintBatch{
		actor: memberIdentity(w.member), revision: revision, memberRevision: w.memberCheck.Revision,
		rows: make(map[string]authoritykv.Value, count),
	}
	for _, write := range writes {
		if strings.HasPrefix(write.Key, prefix) {
			batch.rows[write.Key] = authoritykv.Value{Key: write.Key, Data: bytes.Clone(write.Data), Revision: revision}
		}
	}
	for current := w.hinted.motionHints.Load(); ; current = w.hinted.motionHints.Load() {
		// A writer without an admission cannot replace the collection for
		// this scope, even if its transaction completed with a higher revision.
		if current != nil && (current.tickFloor != 0 || current.revision >= revision) {
			return
		}
		if w.hinted.motionHints.CompareAndSwap(current, batch) {
			return
		}
	}
}
