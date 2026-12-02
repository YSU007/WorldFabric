package authority

import (
	"context"
	"errors"
	"sync"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

type standbyColdBatch struct {
	indices []int
	keys    []string
	rows    []authoritykv.Value
	compact map[string]motionRecordValue
	guards  compactGuardBases
	stats   WorkTickSampleStats
	err     error
}

// loadStandbyColdBatches holds at most a small wave of decoded batches. It
// leaves the final batch for the caller's original control-proof read.
func (s *Store) loadStandbyColdBatches(ctx context.Context, result *WorkSnapshot, pending []int, read readWorkBatch,
	next *workCache, markers workMarkerRevisions, node foundation.NodeID, width int, stats *WorkTickSampleStats,
) ([]int, int, error) {
	var completed int
	var slots [4]standbyColdBatch
	for len(pending) != 0 {
		wave := slots[:0]
		for len(wave) < width {
			count := s.motionPages.workBatchSize(result.Indexed, pending)
			if count == len(pending) {
				break
			}
			batch := standbyColdBatch{indices: pending[:count], keys: make([]string, count),
				compact: make(map[string]motionRecordValue, count), guards: compactGuardBases{actor: next.compactGuardBases.actor}}
			for i, index := range batch.indices {
				batch.keys[i] = s.recordKey(result.Indexed[index])
			}
			pending = pending[count:]
			wave = append(wave, batch)
		}
		if len(wave) == 0 {
			break
		}
		if err := s.readStandbyColdWave(ctx, node, wave, read, stats); err != nil {
			return nil, 0, err
		}
		for i := range wave {
			batch := &wave[i]
			if err := s.admitWorkBatch(result, batch.indices, batch.keys, batch.rows, nil, next, markers, node, true, batch.compact); err != nil {
				return nil, 0, err
			}
			for _, index := range batch.indices {
				if base, found := batch.guards.rows[result.Indexed[index]]; found {
					next.compactGuardBases.rememberEntry(base)
				}
			}
			*batch = standbyColdBatch{}
		}
		completed += len(wave)
	}
	return pending, completed, nil
}

func (s *Store) readStandbyColdWave(ctx context.Context, node foundation.NodeID, wave []standbyColdBatch, read readWorkBatch,
	stats *WorkTickSampleStats,
) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var workers sync.WaitGroup
	started := time.Now()
	for i := range wave {
		batch := &wave[i]
		workers.Add(1)
		go func() {
			defer workers.Done()
			readLogical := batch.stats.observeCanonical(func(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
				return s.motionPages.readWorkRows(ctx, node, keys, batch.compact, read, &batch.guards)
			})
			batch.rows, batch.err = readWorkRows(ctx, readLogical, batch.keys)
			if batch.err != nil {
				cancel()
			}
		}()
	}
	workers.Wait()
	stats.CanonicalRead += time.Since(started)
	var failure error
	for _, batch := range wave {
		stats.CanonicalRequests += batch.stats.CanonicalRequests
		stats.CanonicalRequestedKeys += batch.stats.CanonicalRequestedKeys
		stats.CanonicalValues += batch.stats.CanonicalValues
		if batch.err != nil {
			failure = errors.Join(failure, batch.err)
		}
	}
	return failure
}
