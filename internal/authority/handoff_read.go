package authority

import (
	"context"
	"errors"

	"distributed_world_engine/internal/authoritykv"
)

type readKey func(context.Context, string) (authoritykv.Value, bool, error)

// handoffRead retains exact-key snapshots only for the duration of one CAS
// attempt. All state used to authorize a write is compared by revision.
type handoffRead struct {
	kv     authoritykv.Store
	values map[string]authoritykv.Value
}

func (r *handoffRead) load(ctx context.Context, keys ...string) error {
	batcher, ok := r.kv.(authoritykv.ScopedStore)
	if !ok || len(keys) == 0 {
		return nil
	}
	if r.values == nil {
		r.values = make(map[string]authoritykv.Value, len(keys))
	}
	pending := make([]string, 0, len(keys))
	for _, key := range keys {
		if _, loaded := r.values[key]; !loaded {
			r.values[key] = authoritykv.Value{} // Absent at the snapshot revision.
			pending = append(pending, key)
		}
	}
	if len(pending) == 0 {
		return nil
	}
	values, err := batcher.GetMany(ctx, pending)
	if errors.Is(err, authoritykv.ErrReadLimit) {
		for _, key := range pending {
			delete(r.values, key)
		}
		return nil // Exact point reads retain the same key and CAS checks.
	}
	if err != nil {
		return err
	}
	for _, value := range values {
		r.values[value.Key] = value
	}
	return nil
}

func (r *handoffRead) get(ctx context.Context, key string) (authoritykv.Value, bool, error) {
	if value, loaded := r.values[key]; loaded {
		return value, value.Key != "", nil
	}
	return r.kv.Get(ctx, key)
}
