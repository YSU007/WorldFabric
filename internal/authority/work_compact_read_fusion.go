package authority

import (
	"context"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// Two marker operations and two exact controls share the physical read budget.
const compactFusionPhysicalBudget = authoritykv.MaxReadBatch - 4

type compactFusionReader interface {
	ListPrefixChangesWithRevisionHints(context.Context, string, int64, int, []authoritykv.ExactRevisionHint) (authoritykv.PrefixChangesSnapshot, authoritykv.RevisionExactSnapshot, error)
}

type compactWorkFusion struct {
	ids      []foundation.EntityID
	keys     []string
	hints    []authoritykv.ExactRevisionHint
	previous *compactBaseHints
	snapshot authoritykv.RevisionExactSnapshot
}

func (w *WorkIndex) readCompactWorkFusion(ctx context.Context, prefix string, actor mesh.Identity,
	base *eventWorkMarkers, prior *workCache, stats *WorkTickSampleStats,
) (eventMarkerRead, compactWorkFusion, error) {
	backend, ok := w.markerDeltaBackend().(compactFusionReader)
	if !ok || base == nil || base.rows == nil || base.clusterID == 0 || prior == nil ||
		prior.node != base.node || prior.clusterID != base.clusterID || prior.revision != base.revision ||
		prior.compactBases == nil || prior.compactBases.actor != actor {
		return eventMarkerRead{}, compactWorkFusion{}, nil
	}
	plan := w.store.planCompactFusion(base, prior, actor)
	if len(plan.hints) == 0 {
		return eventMarkerRead{}, compactWorkFusion{}, nil
	}
	stats.CompactReadFusionAttempts++
	stats.CompactBaseHintReads++
	stats.MarkerDeltaAttempts++
	started := time.Now()
	snapshot, exact, err := backend.ListPrefixChangesWithRevisionHints(ctx, prefix, base.revision, maxEventMarkerChanges, plan.hints)
	elapsed := time.Since(started)
	stats.MarkerRead += elapsed
	stats.CompactReadFusionRead += elapsed
	if err == nil {
		if err := w.stickyLineage.check(snapshot.ClusterID); err != nil {
			return eventMarkerRead{}, compactWorkFusion{}, err
		}
		if exact.ClusterID != 0 && exact.ClusterID != snapshot.ClusterID {
			return eventMarkerRead{}, compactWorkFusion{}, w.stickyLineage.reject()
		}
		if exact.Revision != snapshot.Revision || exact.ClusterID != snapshot.ClusterID {
			return eventMarkerRead{}, compactWorkFusion{}, ErrWorkIndexSchema
		}
		for _, row := range exact.Rows {
			if row.Key == plan.keys[0] || row.Key == plan.keys[1] {
				snapshot.Exact = append(snapshot.Exact, row)
			}
		}
	}
	delta, err := w.validateWorkMarkerDelta(prefix, base, snapshot, nil, plan.keys[:2], stats, err)
	if err != nil || !delta.proved {
		stats.CompactReadFusionFallbacks++
		return delta, compactWorkFusion{}, err
	}
	plan.snapshot = exact
	return delta, plan, nil
}

func (s *Store) planCompactFusion(base *eventWorkMarkers, prior *workCache, actor mesh.Identity) compactWorkFusion {
	plan := compactWorkFusion{previous: prior.compactBases}
	var pages int
	var previous uint64
	for _, marker := range base.rows {
		if row, ok := prior.rows[marker.id]; ok && row.marker == marker.revision &&
			len(row.record.Timers) == 0 && row.record.Migration == nil {
			continue
		}
		group := s.motionPages.pageGroup(marker.id)
		if len(plan.ids) == 0 || group != previous {
			pages++
		}
		if len(plan.ids)+1+pages > compactFusionPhysicalBudget {
			break
		}
		plan.ids = append(plan.ids, marker.id)
		previous = group
	}
	if len(plan.ids) == 0 {
		return compactWorkFusion{}
	}
	plan.keys = make([]string, 2, 2+len(plan.ids)+pages)
	plan.keys[0], plan.keys[1] = s.memberKey(actor.Node), s.topologyKey()
	for i, id := range plan.ids {
		plan.keys = append(plan.keys, s.motionPages.physicalRecordKey(s.recordKey(id)))
		group := s.motionPages.pageGroup(id)
		if i == 0 || group != previous {
			plan.keys = append(plan.keys, s.motionPages.pageKey(actor.Node, id))
		}
		previous = group
	}
	plan.hints, _ = compactRevisionHints(plan.keys, plan.previous)
	return plan
}

func (p compactWorkFusion) coversFirst(ids []foundation.EntityID, exact []int) bool {
	if len(p.ids) == 0 || len(exact) < len(p.ids) {
		return false
	}
	for i, id := range p.ids {
		if ids[exact[i]] != id {
			return false
		}
	}
	return true
}

func (w *WorkIndex) compactFusionRead(plan compactWorkFusion, fallback readWorkBatch, next *compactBaseHints,
	stats *WorkTickSampleStats,
) (readWorkBatch, error) {
	rows, err := w.resolveCompactHintRows(plan.snapshot, plan.hints, plan.snapshot.Revision, plan.previous, stats)
	if err != nil {
		return nil, err
	}
	request := make(map[string]authoritykv.Value, len(plan.keys))
	for _, key := range plan.keys {
		request[key] = authoritykv.Value{}
	}
	for _, row := range rows {
		request[row.Key] = row
	}
	return func(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
		if request == nil {
			return fallback(ctx, keys)
		}
		proved := request
		request = nil // A relocation retry must observe a current identified read.
		if len(keys) != len(proved) && len(keys)+2 != len(proved) {
			stats.CompactReadFusionFallbacks++
			return fallback(ctx, keys)
		}
		result := make([]authoritykv.Value, 0, len(keys))
		for _, key := range keys {
			row, present := proved[key]
			if !present {
				stats.CompactReadFusionFallbacks++
				return fallback(ctx, keys)
			}
			if row.Key != "" {
				result = append(result, row)
			}
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := w.stickyLineage.err(); err != nil {
			return nil, err
		}
		stats.CompactReadFusionUses++
		next.rememberBases(w.store.motionPages.basePrefix, result, plan.previous)
		return result, nil
	}, nil
}
