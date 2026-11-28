package authority

import (
	"context"
	"errors"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

const (
	workTickMarkerPage = 2048
	// The remaining operations hold the marker range and both control keys.
	fusedWorkReservedOps = 3
	maxFusedWorkHot      = authoritykv.MaxReadBatch - fusedWorkReservedOps
)

func fusedWorkHotLimit(backend authoritykv.ScopedStore) int {
	provider, ok := backend.(interface{ FusedReadBudget() int })
	if !ok {
		return maxFusedWorkHot
	}
	budget := provider.FusedReadBudget()
	if budget < authoritykv.MaxReadBatch || budget > authoritykv.MaxFusedReadBudget {
		return maxFusedWorkHot
	}
	return budget - fusedWorkReservedOps
}

type fusedWorkSnapshot struct {
	revision int64
	markers  []authoritykv.Value
	exact    map[string]authoritykv.Value
	reused   map[string]struct{}
}

func (w *WorkIndex) readFusedWork(ctx context.Context, prefix string, topology *WorkTickTopology,
	prior *workCache, stats *WorkTickSampleStats,
) (fusedWorkSnapshot, error) {
	backend, ok := w.store.kv.(authoritykv.PrefixExactStore)
	if !ok || prior == nil || prior.hotLimit == 0 || prior.node != topology.actor.Node ||
		prior.markers > workTickMarkerPage || len(prior.hot) > prior.hotLimit {
		return fusedWorkSnapshot{}, nil
	}
	request := make([]string, 0, len(prior.hot)+2)
	for _, id := range prior.hot {
		request = append(request, w.store.recordKey(id))
	}
	request = append(request, w.store.memberKey(topology.actor.Node), w.store.topologyKey())
	stats.FusionAttempted = true
	start := time.Now()
	markers, exact, reused, revision, err := w.readRevisionHints(ctx, topology, prefix, request, stats)
	if !stats.RevisionHintAttempted {
		markers, exact, revision, err = backend.ListWithExact(ctx, prefix, workTickMarkerPage, request)
	}
	stats.FusionRead = time.Since(start)
	if errors.Is(err, authoritykv.ErrReadLimit) || errors.Is(err, authoritykv.ErrTransactionLimit) {
		stats.FusionLimited = true
		stats.RevisionHintFallback = stats.RevisionHintAttempted
		return fusedWorkSnapshot{}, nil
	}
	if err != nil {
		return fusedWorkSnapshot{}, err
	}
	if revision < 1 || revision < prior.revision {
		return fusedWorkSnapshot{}, ErrWorkIndexSchema
	}
	// Keep absent requested keys distinct from never-requested keys.
	rows := make(map[string]authoritykv.Value, len(request))
	for _, key := range request {
		rows[key] = authoritykv.Value{}
	}
	for _, value := range exact {
		old, wanted := rows[value.Key]
		if !wanted || old.Revision != 0 || value.Revision < 1 || value.Revision > revision {
			return fusedWorkSnapshot{}, ErrWorkIndexSchema
		}
		rows[value.Key] = value
	}
	return fusedWorkSnapshot{revision: revision, markers: markers, exact: rows, reused: reused}, nil
}

func (f fusedWorkSnapshot) covers(s *Store, indexed []foundation.EntityID, needed []int) (bool, error) {
	if f.revision == 0 {
		return false, nil
	}
	covered := true
	for _, idx := range needed {
		value, requested := f.exact[s.recordKey(indexed[idx])]
		if !requested {
			covered = false
		} else if value.Revision == 0 {
			// A current marker and absent canonical key at the same
			// store revision violate the work index's write contract.
			return false, ErrWorkIndexSchema
		}
	}
	return covered, nil
}

func (f fusedWorkSnapshot) readExact(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows := make([]authoritykv.Value, 0, len(keys))
	for _, key := range keys {
		value, found := f.exact[key]
		if !found || value.Revision == 0 {
			return nil, ErrWorkIndexSchema
		}
		rows = append(rows, value)
	}
	return rows, nil
}

func (p *WorkTickTopology) rememberFusedControls(exact map[string]authoritykv.Value) {
	member := p.store.memberKey(p.actor.Node)
	topology := p.store.topologyKey()
	p.reads.values = map[string]authoritykv.Value{member: exact[member], topology: exact[topology]}
}
