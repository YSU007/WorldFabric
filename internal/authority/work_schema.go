package authority

import (
	"context"
	"errors"
	"slices"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

const (
	workSchemaV1      = 1
	workSchemaV2      = 2
	workSchemaRebuild = 0x82
)

var (
	ErrWorkIndexUpgrade = errors.New("revisioned work index upgrade is pending; finish it before starting a worker")
	ErrWorkIndexOnline  = errors.New("revisioned work index upgrade requires all namespace members to stop")
	errWorkSchemaChange = errors.New("work index schema changed during backfill")
)

// EnsureWorkIndex opens the deployed index and backfills a legacy namespace
// at version 1. Version 2 activation is an explicit offline operation.
func (s *Store) EnsureWorkIndex(ctx context.Context) (*WorkIndex, error) {
	return s.ensureWorkIndex(ctx, false, 0)
}

// EnsureRevisionedWorkIndex upgrades a stopped namespace and opens the
// resulting revisioned index. All legacy binaries must be stopped before
// invoking this method and kept stopped throughout the upgrade.
func (s *Store) EnsureRevisionedWorkIndex(ctx context.Context) (*WorkIndex, error) {
	return s.EnsureRevisionedWorkIndexWithCacheRows(ctx, 0)
}

// EnsureRevisionedWorkIndexWithCacheRows sets a cold-row limit on the new
// handle. Zero uses the default and every handle keeps the same byte limit.
func (s *Store) EnsureRevisionedWorkIndexWithCacheRows(ctx context.Context, rows int) (*WorkIndex, error) {
	if rows < 0 || rows > mesh.MaxWorkCacheRows {
		return nil, errors.New("invalid revisioned work cache row limit")
	}
	return s.ensureWorkIndex(ctx, true, rows)
}

func (s *Store) ensureWorkIndex(ctx context.Context, wantRevisioned bool, cacheRows int) (*WorkIndex, error) {
	if _, ok := s.kv.(authoritykv.ScopedStore); !ok {
		return nil, ErrWorkIndexBackend
	}
	for {
		schema, phase, err := s.workSchema(ctx)
		if err != nil {
			return nil, err
		}
		if phase == workSchemaV2 || (phase == workSchemaV1 && !wantRevisioned) {
			return &WorkIndex{store: s, revisioned: phase == workSchemaV2, cacheRows: cacheRows}, nil
		}
		want := byte(workSchemaV1)
		if wantRevisioned {
			if err := s.checkIndexOffline(ctx, schema); err != nil {
				if errors.Is(err, errWorkSchemaChange) {
					continue
				}
				return nil, err
			}
			if phase != workSchemaRebuild {
				if err := s.beginWorkIndexUpgrade(ctx, schema); err != nil {
					return nil, err
				}
				// Recheck members after fencing new admissions.
				continue
			}
			want = workSchemaV2
		} else if phase == workSchemaRebuild {
			return nil, ErrWorkIndexUpgrade
		}
		done, err := s.rebuildWorkIndex(ctx, schema, want)
		if err != nil {
			return nil, err
		}
		if done {
			return &WorkIndex{store: s, revisioned: want == workSchemaV2, cacheRows: cacheRows}, nil
		}
	}
}

func (s *Store) beginWorkIndexUpgrade(ctx context.Context, old authoritykv.Check) error {
	_, err := s.kv.Transact(ctx, []authoritykv.Check{old}, []authoritykv.Write{{Key: old.Key, Data: []byte{workSchemaRebuild}}})
	if errors.Is(err, authoritykv.ErrResultUnknown) {
		_, phase, readErr := s.workSchema(ctx)
		if readErr == nil && (phase == workSchemaRebuild || phase == workSchemaV2) {
			return nil
		}
		return errors.Join(err, readErr)
	}
	return err
}

func (s *Store) checkIndexOffline(ctx context.Context, expected authoritykv.Check) error {
	members, err := s.Members(ctx)
	if err != nil || len(members) == 0 {
		return err
	}
	current, _, err := s.workSchema(ctx)
	if err != nil {
		return err
	}
	if current.Revision != expected.Revision {
		return errWorkSchemaChange
	}
	return ErrWorkIndexOnline
}

func (s *Store) workSchema(ctx context.Context) (authoritykv.Check, byte, error) {
	key := s.workSchemaKey()
	value, found, err := s.kv.Get(ctx, key)
	check := authoritykv.Check{Key: key, Revision: value.Revision}
	if err != nil || !found {
		return check, 0, err
	}
	if value.Revision <= 0 || len(value.Data) != 1 {
		return check, 0, ErrWorkIndexSchema
	}
	switch value.Data[0] {
	case workSchemaV1, workSchemaV2, workSchemaRebuild:
		return check, value.Data[0], nil
	default:
		return check, 0, ErrWorkIndexSchema
	}
}

func (s *Store) rebuildWorkIndex(ctx context.Context, check authoritykv.Check, desired byte) (bool, error) {
	records, err := s.List(ctx)
	if err != nil {
		return false, err
	}
	for batch := range slices.Chunk(records, workIndexBatch) {
		if err := s.fillWorkIndex(ctx, check, batch); err != nil {
			if errors.Is(err, errWorkSchemaChange) {
				return false, nil
			}
			return false, err
		}
	}
	if desired == workSchemaV2 {
		if err := s.checkIndexOffline(ctx, check); err != nil {
			if errors.Is(err, errWorkSchemaChange) {
				return false, nil
			}
			return false, err
		}
	}
	ok, err := s.kv.Transact(ctx, []authoritykv.Check{check}, []authoritykv.Write{{Key: check.Key, Data: []byte{desired}}})
	if errors.Is(err, authoritykv.ErrResultUnknown) {
		_, phase, readErr := s.workSchema(ctx)
		if phase == desired && readErr == nil {
			return true, nil
		}
		return false, errors.Join(err, readErr)
	}
	return ok, err
}

func (s *Store) fillWorkIndex(ctx context.Context, schema authoritykv.Check, rows []Record) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		checks := []authoritykv.Check{schema}
		var writes []authoritykv.Write
		for _, row := range rows {
			if row.Deleted {
				continue
			}
			checks = append(checks, s.recordCheck(row))
			writes = s.workUpdates(writes, workRecipients{}, row)
		}
		if len(writes) == 0 {
			return nil
		}
		ok, err := s.kv.Transact(ctx, checks, writes)
		if ok || err != nil {
			return err
		}
		current, _, err := s.workSchema(ctx)
		if err != nil {
			return err
		}
		if current.Revision != schema.Revision {
			return errWorkSchemaChange
		}
		if len(rows) > 1 {
			mid := len(rows) / 2
			if err := s.fillWorkIndex(ctx, schema, rows[:mid]); err != nil {
				return err
			}
			return s.fillWorkIndex(ctx, schema, rows[mid:])
		}
		row, err := s.Get(ctx, rows[0].Authority.Entity)
		if err != nil {
			return err
		}
		rows = []Record{row}
	}
}
