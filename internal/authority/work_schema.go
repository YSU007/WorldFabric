package authority

import (
	"context"
	"errors"
	"slices"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

const (
	workSchemaV1        byte = 1
	workSchemaV2        byte = 2
	workSchemaV3        byte = 3
	workSchemaV4        byte = 4
	workSchemaV5        byte = 5
	workSchemaRebuild   byte = 0x82
	workSchemaV3Rebuild byte = 0x83
	workSchemaV4Rebuild byte = 0x84
	workSchemaV5Clean   byte = 0x85
	workSchemaV5Rebuild byte = 0x95
)

var (
	ErrWorkIndexUpgrade           = errors.New("revisioned work index upgrade is pending; finish it before starting a worker")
	ErrWorkIndexOnline            = errors.New("revisioned work index upgrade requires all namespace members to stop")
	ErrEventTimerIndexRequired    = errors.New("authority namespace requires the version 3 event timer work index")
	ErrEventTimerIndexNotReady    = errors.New("version 3 event timer work index must be opened before attaching")
	ErrEventSettledIndexRequired  = errors.New("authority namespace requires the version 4 event settled work index")
	ErrEventSettledIndexNotReady  = errors.New("version 4 event settled work index must be opened before attaching")
	ErrEventDeadlineIndexRequired = errors.New("authority namespace requires the version 5 event deadline work index")
	ErrEventDeadlineIndexNotReady = errors.New("version 5 event deadline work index must be opened before attaching")
	errWorkSchemaChange           = errors.New("work index schema changed during backfill")
)

func rebuildingWorkSchema(phase byte) bool {
	return phase == workSchemaRebuild || phase == workSchemaV3Rebuild || phase == workSchemaV4Rebuild || phase == workSchemaV5Clean || phase == workSchemaV5Rebuild
}

func deployedWorkSchema(phase byte) bool {
	return phase >= workSchemaV1 && phase <= workSchemaV5
}

// EnsureWorkIndex opens the deployed index and backfills a legacy namespace
// at version 1. Version 2 activation is an explicit offline operation.
func (s *Store) EnsureWorkIndex(ctx context.Context) (*WorkIndex, error) {
	return s.ensureWorkIndex(ctx, workSchemaV1, 0)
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
	return s.ensureWorkIndex(ctx, workSchemaV2, rows)
}

// EnsureEventTimerWorkIndex activates or opens version 3. Activation requires
// stopping all existing workers and keeping incompatible writers stopped.
func (s *Store) EnsureEventTimerWorkIndex(ctx context.Context, rows int) (*WorkIndex, error) {
	if rows < 0 || rows > mesh.MaxWorkCacheRows {
		return nil, errors.New("invalid revisioned work cache row limit")
	}
	return s.ensureWorkIndex(ctx, workSchemaV3, rows)
}

// EnsureEventSettledWorkIndex activates or opens version 4. Stop namespace
// workers and incompatible maintenance writers before activation and keep
// incompatible binaries stopped after activation.
func (s *Store) EnsureEventSettledWorkIndex(ctx context.Context, rows int) (*WorkIndex, error) {
	if rows < 0 || rows > mesh.MaxWorkCacheRows {
		return nil, errors.New("invalid revisioned work cache row limit")
	}
	return s.ensureWorkIndex(ctx, workSchemaV4, rows)
}

// EnsureEventDeadlineWorkIndex activates or opens version 5. Activate it
// with every canonical writer stopped and all topology plans resolved.
func (s *Store) EnsureEventDeadlineWorkIndex(ctx context.Context, rows int) (*WorkIndex, error) {
	if rows < 0 || rows > mesh.MaxWorkCacheRows {
		return nil, errors.New("invalid revisioned work cache row limit")
	}
	return s.ensureWorkIndex(ctx, workSchemaV5, rows)
}

func (s *Store) ensureWorkIndex(ctx context.Context, desired byte, cacheRows int) (*WorkIndex, error) {
	if _, ok := s.kv.(authoritykv.ScopedStore); !ok {
		return nil, ErrWorkIndexBackend
	}
	if desired == workSchemaV5 {
		if _, ok := s.kv.(authoritykv.WindowStore); !ok {
			return nil, ErrWorkIndexBackend
		}
	}
	pending := workSchemaRebuild
	switch desired {
	case workSchemaV3:
		pending = workSchemaV3Rebuild
	case workSchemaV4:
		pending = workSchemaV4Rebuild
	case workSchemaV5:
		pending = workSchemaV5Clean
	}
	open := func(check authoritykv.Check, phase byte) *WorkIndex {
		s.rememberEventWriterSchema(check, phase)
		return &WorkIndex{store: s, revisioned: phase != workSchemaV1,
			timerRevisioned: phase >= workSchemaV3, settledRevisioned: phase >= workSchemaV4, deadlineRevisioned: phase == workSchemaV5, cacheRows: cacheRows}
	}
	for {
		schema, phase, err := s.workSchema(ctx)
		if err != nil {
			return nil, err
		}
		if phase == desired || (desired == workSchemaV1 && phase == workSchemaV2) {
			return open(schema, phase), nil
		}
		if phase == workSchemaV5 {
			return nil, ErrEventDeadlineIndexRequired
		}
		if phase == workSchemaV4 && desired < workSchemaV4 {
			return nil, ErrEventSettledIndexRequired
		}
		if phase == workSchemaV3 && desired < workSchemaV3 {
			return nil, ErrEventTimerIndexRequired
		}
		if desired == workSchemaV5 {
			if err := s.upgradeEventDeadlineIndex(ctx, schema, phase); err != nil {
				return nil, err
			}
			continue
		}
		if rebuildingWorkSchema(phase) && (desired == workSchemaV1 || phase != pending) {
			return nil, ErrWorkIndexUpgrade
		}
		if desired != workSchemaV1 {
			if err := s.checkIndexOffline(ctx, schema); err != nil {
				if errors.Is(err, errWorkSchemaChange) {
					continue
				}
				return nil, err
			}
			if phase != pending {
				if err := s.beginWorkIndexUpgrade(ctx, schema, pending, desired); err != nil {
					return nil, err
				}
				// Recheck members after fencing new admissions.
				continue
			}
		}
		if _, err := s.rebuildWorkIndex(ctx, schema, desired); err != nil {
			return nil, err
		}
	}
}

func (s *Store) beginWorkIndexUpgrade(ctx context.Context, old authoritykv.Check, pending, desired byte) error {
	_, err := s.transact(ctx, []authoritykv.Check{old}, []authoritykv.Write{{Key: old.Key, Data: []byte{pending}}})
	if errors.Is(err, authoritykv.ErrResultUnknown) {
		_, phase, readErr := s.workSchema(ctx)
		if readErr == nil && (phase == pending || phase == desired) {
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
	return s.readWorkSchema(ctx, s.kv.Get)
}

func (s *Store) readWorkSchema(ctx context.Context, get readKey) (authoritykv.Check, byte, error) {
	key := s.workSchemaKey()
	value, found, err := get(ctx, key)
	check := authoritykv.Check{Key: key, Revision: value.Revision}
	if err != nil || !found {
		return check, 0, err
	}
	if value.Revision <= 0 || len(value.Data) != 1 {
		return check, 0, ErrWorkIndexSchema
	}
	switch value.Data[0] {
	case workSchemaV1, workSchemaV2, workSchemaV3, workSchemaV4, workSchemaV5, workSchemaRebuild, workSchemaV3Rebuild, workSchemaV4Rebuild, workSchemaV5Clean, workSchemaV5Rebuild:
		return check, value.Data[0], nil
	default:
		return check, 0, ErrWorkIndexSchema
	}
}

func (s *Store) rebuildWorkIndex(ctx context.Context, check authoritykv.Check, desired byte) (bool, error) {
	var err error
	if desired >= workSchemaV3 {
		err = s.backfillEventWorkIndex(ctx, check)
	} else {
		err = s.backfillLegacyWorkIndex(ctx, check)
	}
	if errors.Is(err, errWorkSchemaChange) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if desired != workSchemaV1 {
		if err := s.checkIndexOffline(ctx, check); err != nil {
			if errors.Is(err, errWorkSchemaChange) {
				return false, nil
			}
			return false, err
		}
	}
	ok, err := s.transact(ctx, []authoritykv.Check{check}, []authoritykv.Write{{Key: check.Key, Data: []byte{desired}}})
	if errors.Is(err, authoritykv.ErrResultUnknown) {
		_, phase, readErr := s.workSchema(ctx)
		if phase == desired && readErr == nil {
			return true, nil
		}
		return false, errors.Join(err, readErr)
	}
	return ok, err
}

func (s *Store) backfillLegacyWorkIndex(ctx context.Context, check authoritykv.Check) error {
	records, err := s.List(ctx)
	if err != nil {
		return err
	}
	for batch := range slices.Chunk(records, workIndexBatch) {
		if err := s.fillWorkIndex(ctx, check, batch); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) backfillEventWorkIndex(ctx context.Context, check authoritykv.Check) error {
	const pageRows = 256
	cursor := ""
	for {
		values, more, err := authoritykv.ReadPage(ctx, s.kv, s.prefix+"records/", cursor, pageRows)
		if err != nil {
			return err
		}
		if more && (len(values) == 0 || values[len(values)-1].Key <= cursor) {
			return ErrWorkIndexSchema
		}
		records, err := s.decodeList(values, false)
		if err != nil {
			return err
		}
		for batch := range slices.Chunk(records, workIndexBatch) {
			if err := s.fillWorkIndex(ctx, check, batch); err != nil {
				return err
			}
		}
		if !more {
			return nil
		}
		cursor = values[len(values)-1].Key
	}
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
		ok, err := s.transact(ctx, checks, writes)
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
