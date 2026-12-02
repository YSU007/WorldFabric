package authority

import (
	"context"
	"errors"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// TryCommitColdVelocitiesWithGuardRebase optionally keeps same-page base
// witnesses after a confirmed write. The Tick's motion writer, when present,
// may already hold the latest cache pointer after guarded movement or stops.
func (p *WorkTickTopology) TryCommitColdVelocitiesWithGuardRebase(ctx context.Context, writer *MotionWriter,
	actor mesh.Identity, cell foundation.CellID, topologyRevision int64, inputs []MotionVelocityInput,
) ([]Record, bool, error) {
	if p.stickyLineage != nil {
		if err := p.stickyLineage.err(); err != nil {
			return nil, false, err
		}
	}
	if p.rosterAck == nil || actor != p.actor {
		return p.TryCommitColdVelocities(ctx, actor, cell, topologyRevision, inputs)
	}
	sample := p.compactGuardSample
	if writer != nil {
		if writer.rosterAck != p.rosterAck {
			return p.TryCommitColdVelocities(ctx, actor, cell, topologyRevision, inputs)
		}
		writer.compactMu.Lock()
		defer writer.compactMu.Unlock()
		return p.store.tryCommitColdVelocities(ctx, actor, cell, topologyRevision, inputs, p.rosterAck, &writer.compactGuardSample, writer)
	}
	return p.store.tryCommitColdVelocities(ctx, actor, cell, topologyRevision, inputs, p.rosterAck, &sample, nil)
}

type coldVelocityGuardRebase struct {
	sample   *compactGuardSample
	observed int64
	guards   map[uint64]authoritykv.Check
	bases    []compactGuardBaseWrite
}

func (s *motionPageStore) readColdVelocitySnapshot(ctx context.Context, actor mesh.Identity, addresses []string,
	pages map[string]foundation.EntityID, roster *rosterWriteCursor, sample *compactGuardSample, allowUnidentified bool,
) ([]authoritykv.Value, *coldVelocityGuardRebase, error) {
	identified, canIdentify := s.raw.(authoritykv.IdentifiedStore)
	_, canConfirm := s.revisions.(authoritykv.ClusterRevisionStore)
	if canIdentify && canConfirm && roster != nil && sample != nil {
		minimum := roster.coldGuardFloor(actor, sample)
		if minimum != 0 {
			var snapshot authoritykv.IdentifiedSnapshot
			values, err := s.readWorkPageSnapshot(ctx, actor.Node, addresses, pages, func(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
				var err error
				snapshot, err = sample.index.readStickyExactSnapshot(ctx, identified, keys, minimum)
				return snapshot.Values, err
			})
			if err == nil {
				if snapshot.ClusterID != sample.cache.clusterID {
					return nil, nil, sample.index.stickyLineage.reject()
				}
				return values, &coldVelocityGuardRebase{sample: sample, observed: snapshot.Revision}, nil
			}
			if !errors.Is(err, authoritykv.ErrReadLimit) && !errors.Is(err, authoritykv.ErrTransactionLimit) {
				return nil, nil, err
			}
		}
	}
	if !allowUnidentified {
		return nil, nil, nil
	}
	values, err := s.readPagesAndKeys(ctx, addresses, pages, s.raw.GetMany)
	return values, nil, err
}

// A sample and its roster must name the same retained cache generation.
// Other workers can advance the global revision before the cold exact read.
func (c *rosterWriteCursor) coldGuardFloor(actor mesh.Identity, sample *compactGuardSample) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	cache := sample.cache
	if c.blocked || cache == nil || cache.clusterID == 0 || cache.clusterID != c.base.clusterID ||
		cache.revision != c.base.revision || sample.index != c.index || c.index.cached.Load() != cache ||
		c.index.stickyMarkers.Load() != c.base || cache.compactGuardBases == nil ||
		cache.compactGuardBases.actor != actor || len(cache.compactGuardBases.rows) == 0 {
		return 0
	}
	return max(cache.revision, c.revision)
}

// Only a guard observed in the same exact fetch as the cold records and
// matching at least one retained base in that cohort is worth comparing.
func (r *coldVelocityGuardRebase) selectGuards(backend *motionPageStore, actor mesh.Identity,
	values []authoritykv.Value, pages map[string]foundation.EntityID,
) {
	revisions := backend.workBaseGuardRevisions(values, len(pages))
	observed := make(map[uint64]authoritykv.Check, len(revisions))
	for _, id := range pages {
		key := backend.baseGuardKey(actor.Node, id)
		if revision := revisions[key]; revision != 0 {
			observed[backend.pageGroup(id)] = authoritykv.Check{Key: key, Revision: revision}
		}
	}
	r.guards = make(map[uint64]authoritykv.Check, len(observed))
	for id, base := range r.sample.cache.compactGuardBases.rows {
		group := backend.pageGroup(id)
		if guard := observed[group]; guard.Revision != 0 && guard.Revision == base.guard {
			r.guards[group] = guard
		}
	}
}

func (r *coldVelocityGuardRebase) trackBase(backend *motionPageStore, id foundation.EntityID,
	index int, base authoritykv.Check, data []byte,
) {
	group := backend.pageGroup(id)
	prior := r.guards[group].Revision
	if prior == 0 {
		return
	}
	if base.Revision <= 0 || base.Revision > prior {
		delete(r.guards, group)
		return
	}
	r.bases = append(r.bases, compactGuardBaseWrite{index: index, priorGuard: prior, size: len(base.Key) + len(data)})
}

func (s *Store) tryColdVelocityGuardRebase(ctx context.Context, roster *rosterWriteCursor, rebase *coldVelocityGuardRebase,
	checks []authoritykv.Check, writes, stamps []authoritykv.Write, encodedBytes int,
) (bool, int64, error) {
	if rebase == nil || len(rebase.guards) == 0 || len(stamps) != 1 ||
		len(checks)+len(rebase.guards)+2 > maxMotionOperationsPerList ||
		rebase.sample.index.cached.Load() != rebase.sample.cache {
		return false, 0, nil
	}
	// encodedBytes already includes the placement fence and stamp write.
	guardBytes := 0
	for _, guard := range rebase.guards {
		guardBytes += len(guard.Key)
	}
	if encodedBytes+guardBytes+len(stamps[0].Key) > maxMotionBytes {
		return false, 0, nil
	}
	guarded := checks
	for _, guard := range rebase.guards {
		guarded = append(guarded, guard)
	}
	return s.tryRosterWriteAfter(ctx, roster, guarded, writes, stamps, encodedBytes+guardBytes-len(s.placementWriteFence.Key), true,
		rebase.observed)
}

func (r *coldVelocityGuardRebase) confirm(roster *rosterWriteCursor, revision int64, results []Record) {
	roster.mu.Lock()
	defer roster.mu.Unlock()
	if roster.blocked || roster.revision != revision || roster.index.stickyMarkers.Load() != roster.base {
		return
	}
	pages := roster.index.store.motionPages
	confirmed := r.bases[:0]
	for _, write := range r.bases {
		id := results[write.index].Authority.Entity
		if r.guards[pages.pageGroup(id)].Revision == write.priorGuard {
			confirmed = append(confirmed, write)
		}
	}
	if len(confirmed) != 0 {
		previous := r.sample.cache
		r.sample.rebase(revision, results, confirmed)
		if r.sample.cache != previous {
			roster.cache = r.sample.cache
		}
	}
}
