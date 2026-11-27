package authority

import (
	"context"
	"errors"

	"distributed_world_engine/internal/authoritykv"
)

type readKey func(context.Context, string) (authoritykv.Value, bool, error)

// exactRead groups point reads within one operation or CAS attempt. A later
// load may have a different snapshot. Writes still compare every affected key.
type exactRead struct {
	kv     authoritykv.Store
	values map[string]authoritykv.Value
}

func (r *exactRead) load(ctx context.Context, keys ...string) error {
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

func (r *exactRead) get(ctx context.Context, key string) (authoritykv.Value, bool, error) {
	if value, loaded := r.values[key]; loaded {
		return value, value.Key != "", nil
	}
	if r.kv == nil {
		// A snapshot-only proof cannot be extended with a later point read.
		return authoritykv.Value{}, false, authoritykv.ErrUnavailable
	}
	return r.kv.Get(ctx, key)
}
