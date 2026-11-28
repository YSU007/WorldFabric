package authority

import (
	"context"
	"errors"
	"slices"

	"distributed_world_engine/internal/authoritykv"
)

const deadlineBackfillPage = 128

func (s *Store) upgradeEventDeadlineIndex(ctx context.Context, schema authoritykv.Check, phase byte) error {
	if rebuildingWorkSchema(phase) && phase != workSchemaV5Clean && phase != workSchemaV5Rebuild {
		return ErrWorkIndexUpgrade
	}
	if err := s.checkIndexOffline(ctx, schema); err != nil {
		if errors.Is(err, errWorkSchemaChange) {
			return nil
		}
		return err
	}
	var next byte
	switch phase {
	case workSchemaV5Clean:
		for _, stem := range [...]string{eventDeadlineStem, eventRecoveryStem} {
			if err := s.clearEventIndex(ctx, schema, s.prefix+stem); err != nil {
				if errors.Is(err, errWorkSchemaChange) {
					return nil
				}
				return err
			}
		}
		next = workSchemaV5Rebuild
	case workSchemaV5Rebuild:
		if err := s.backfillEventDeadlines(ctx, schema); err != nil {
			if errors.Is(err, errWorkSchemaChange) {
				return nil
			}
			return err
		}
		next = workSchemaV5
	default:
		next = workSchemaV5Clean
	}
	checks := []authoritykv.Check{schema}
	for _, key := range [...]string{s.geometryKey(), s.standbyRecoveryKey()} {
		check, err := s.checkAt(ctx, key)
		if err != nil {
			return err
		}
		if check.Revision != 0 {
			return ErrFrozen
		}
		checks = append(checks, check)
	}
	writes := []authoritykv.Write{{Key: schema.Key, Data: []byte{next}}}
	if next == workSchemaV5Clean {
		fence := s.eventDeadlineFenceKey()
		existing, err := s.checkAt(ctx, fence)
		if err != nil {
			return err
		}
		if existing.Revision != 0 {
			current, _, err := s.workSchema(ctx)
			if err == nil && current.Revision == schema.Revision {
				return ErrWorkIndexSchema
			}
			return err
		}
		checks = append(checks, existing)
		writes = append(writes, authoritykv.Write{Key: fence, Data: eventWorkIndexV1})
	}
	ok, err := s.kv.Transact(ctx, checks, writes)
	if !ok && errors.Is(err, authoritykv.ErrResultUnknown) {
		current, _, readErr := s.workSchema(ctx)
		if readErr == nil && current.Revision != schema.Revision {
			return nil
		}
		return errors.Join(err, readErr)
	}
	return err
}

func (s *Store) clearEventIndex(ctx context.Context, schema authoritykv.Check, prefix string) error {
	for {
		rows, _, err := authoritykv.ReadPage(ctx, s.kv, prefix, "", workIndexBatch)
		if err != nil || len(rows) == 0 {
			return err
		}
		writes := make([]authoritykv.Write, 0, len(rows))
		for _, row := range rows {
			writes = append(writes, authoritykv.Write{Key: row.Key, Delete: true})
		}
		if err := s.commitEventIndexPage(ctx, []authoritykv.Check{schema}, writes); err != nil {
			return err
		}
	}
}

func (s *Store) backfillEventDeadlines(ctx context.Context, schema authoritykv.Check) error {
	cursor := ""
	for {
		values, more, err := authoritykv.ReadPage(ctx, s.kv, s.prefix+"records/", cursor, deadlineBackfillPage)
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
			if err := s.fillEventDeadlines(ctx, schema, batch); err != nil {
				return err
			}
		}
		if !more {
			return nil
		}
		cursor = values[len(values)-1].Key
	}
}

func (s *Store) fillEventDeadlines(ctx context.Context, schema authoritykv.Check, rows []Record) error {
	checks := []authoritykv.Check{schema}
	var writes []authoritykv.Write
	for _, row := range rows {
		if row.Deleted {
			continue
		}
		checks = append(checks, s.recordCheck(row))
		work := workTargets(row)
		writes = s.appendScopeWork(writes, workRecipients{}, work, row.Authority)
		var err error
		writes, err = s.appendDeadlineWork(writes, workRecipients{}, work, row.Authority.Entity)
		if err != nil {
			return err
		}
	}
	if len(writes) == 0 {
		return nil
	}
	err := s.commitEventIndexPage(ctx, checks, writes)
	if errors.Is(err, authoritykv.ErrTransactionLimit) && len(rows) > 1 {
		mid := len(rows) / 2
		if err := s.fillEventDeadlines(ctx, schema, rows[:mid]); err != nil {
			return err
		}
		return s.fillEventDeadlines(ctx, schema, rows[mid:])
	}
	return err
}

func (s *Store) commitEventIndexPage(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) error {
	ok, err := s.kv.Transact(ctx, checks, writes)
	if ok || err != nil {
		// Unknown outcomes leave the phase unchanged. The next offline
		// opener repeats equivalent deletions or reconstructs the same keys.
		return err
	}
	current, _, err := s.workSchema(ctx)
	if err != nil {
		return err
	}
	if current.Revision != checks[0].Revision {
		return errWorkSchemaChange
	}
	// Shifting canonical revisions while the namespace is stopped invalidates
	// the offline proof. Leave the phase pending and require reconciliation.
	return ErrConflict
}
