package authority

import (
	"context"
	"errors"
	"sync/atomic"

	"distributed_world_engine/internal/authoritykv"
)

type stickyWorkLineage struct {
	cluster atomic.Uint64
	changed atomic.Bool
}

func (l *stickyWorkLineage) err() error {
	if l.changed.Load() {
		return errors.Join(ErrWorkIndexSchema, authoritykv.ErrClusterChanged)
	}
	return nil
}

func (l *stickyWorkLineage) reject() error {
	l.changed.Store(true)
	return errors.Join(ErrWorkIndexSchema, authoritykv.ErrClusterChanged)
}

func (l *stickyWorkLineage) check(clusterID uint64) error {
	if err := l.err(); err != nil {
		return err
	}
	if clusterID == 0 {
		return ErrWorkIndexSchema
	}
	known := l.cluster.Load()
	if known == 0 && !l.cluster.CompareAndSwap(0, clusterID) {
		known = l.cluster.Load()
	}
	if known != 0 && known != clusterID {
		return l.reject()
	}
	return l.err()
}

func (w *WorkIndex) readStickyFull(ctx context.Context, read authoritykv.IdentifiedStore, prefix string) (authoritykv.IdentifiedSnapshot, error) {
	snapshot, err := read.ListIdentifiedPrefix(ctx, prefix, workTickMarkerPage)
	if errors.Is(err, authoritykv.ErrClusterChanged) {
		return authoritykv.IdentifiedSnapshot{}, w.stickyLineage.reject()
	}
	if err != nil {
		return authoritykv.IdentifiedSnapshot{}, err
	}
	if err := w.stickyLineage.check(snapshot.ClusterID); err != nil {
		return authoritykv.IdentifiedSnapshot{}, err
	}
	if snapshot.Revision <= 0 {
		return authoritykv.IdentifiedSnapshot{}, ErrWorkIndexSchema
	}
	return snapshot, nil
}

func (w *WorkIndex) readStickyExact(ctx context.Context, read authoritykv.IdentifiedStore, keys []string, minimum int64) ([]authoritykv.Value, error) {
	snapshot, err := w.readStickyExactSnapshot(ctx, read, keys, minimum)
	return snapshot.Values, err
}

func (w *WorkIndex) readStickyExactSnapshot(ctx context.Context, read authoritykv.IdentifiedStore,
	keys []string, minimum int64,
) (authoritykv.IdentifiedSnapshot, error) {
	if err := w.stickyLineage.err(); err != nil {
		return authoritykv.IdentifiedSnapshot{}, err
	}
	snapshot, err := read.GetManyWithIdentity(ctx, keys)
	if errors.Is(err, authoritykv.ErrClusterChanged) {
		return authoritykv.IdentifiedSnapshot{}, w.stickyLineage.reject()
	}
	if err != nil {
		return authoritykv.IdentifiedSnapshot{}, err
	}
	if err := w.stickyLineage.check(snapshot.ClusterID); err != nil {
		return authoritykv.IdentifiedSnapshot{}, err
	}
	if snapshot.Revision <= 0 || snapshot.Revision < minimum {
		return authoritykv.IdentifiedSnapshot{}, ErrWorkIndexSchema
	}
	next := 0
	for _, row := range snapshot.Values {
		for next < len(keys) && keys[next] != row.Key {
			next++
		}
		if next == len(keys) || row.Revision <= 0 || row.Revision > snapshot.Revision {
			return authoritykv.IdentifiedSnapshot{}, ErrWorkIndexSchema
		}
		next++
	}
	return snapshot, nil
}
