package authority

import (
	"context"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

const (
	eventDeadlineStem = "event-deadline/v1/"
	eventRecoveryStem = "event-recovery/v1/"
)

var eventWorkIndexV1 = []byte{1}

type eventWriterSchema struct {
	check   authoritykv.Check
	phase   byte
	version int64
}

func (s *Store) eventDeadlinePrefix(node foundation.NodeID) string {
	return s.prefix + eventDeadlineStem + part(string(node)) + "/"
}

func (s *Store) eventRecoveryPrefix(node foundation.NodeID) string {
	return s.prefix + eventRecoveryStem + part(string(node)) + "/"
}

func (s *Store) eventWorkKeys(work eventWorkMembership, id foundation.EntityID) (keys [3]string, err error) {
	if work.deadlineOwner != "" {
		suffix, err := encodeEventDeadline(work.deadline)
		if err != nil {
			return keys, err
		}
		keys[0] = s.eventDeadlinePrefix(work.deadlineOwner) + suffix
	}
	for i, node := range work.recovery {
		if node != "" {
			keys[1+i] = s.eventRecoveryPrefix(node) + idPart(id)
		}
	}
	return keys, nil
}

func (s *Store) eventDeadlineFenceKey() string {
	return s.prefix + "event-deadline-fence"
}

func (s *Store) eventWriterMode(schema authoritykv.Check, phase byte) eventWriterSchema {
	check := schema
	if phase < workSchemaV5 {
		// Legacy modes can change from absent to V1 online. Only V5
		// activation installs this independent, permanent write fence.
		check = authoritykv.Check{Key: s.eventDeadlineFenceKey()}
	}
	return eventWriterSchema{check: check, phase: phase, version: schema.Revision}
}

func (s *Store) cachedEventWriterSchema(ctx context.Context) (eventWriterSchema, error) {
	if cached := s.eventWriter.Load(); cached != nil {
		return *cached, nil
	}
	check, phase, err := s.workSchema(ctx)
	return s.eventWriterMode(check, phase), err
}

// appendCanonicalWork maintains both work indexes in the enclosing canonical
// transaction. Only changes in deadline or recovery membership need the
// schema fence. Membership must be derived before mutating the old record.
func (s *Store) appendCanonicalWork(ctx context.Context, checks *[]authoritykv.Check, writes []authoritykv.Write,
	before workRecipients, after Record,
) ([]authoritykv.Write, error) {
	next := workTargets(after)
	writes = s.appendScopeWork(writes, before, next, after.Authority)
	if before.event == next.event && before.eventErr == nil && next.eventErr == nil {
		return writes, nil
	}
	schema, err := s.cachedEventWriterSchema(ctx)
	if err != nil {
		return nil, err
	}
	if schema.phase == workSchemaV5Clean || schema.phase == workSchemaV5Rebuild {
		return nil, ErrWorkIndexUpgrade
	}
	compared := false
	for _, check := range *checks {
		if check.Key == schema.check.Key {
			if check.Revision != schema.check.Revision {
				return nil, errWorkSchemaChange
			}
			compared = true
			break
		}
	}
	if !compared {
		*checks = append(*checks, schema.check)
	}
	if schema.phase != workSchemaV5 {
		return writes, nil
	}
	return s.appendDeadlineWork(writes, before, next, after.Authority.Entity)
}

func (s *Store) appendDeadlineWork(writes []authoritykv.Write, before, next workRecipients,
	id foundation.EntityID,
) ([]authoritykv.Write, error) {
	if before.eventErr != nil {
		return nil, before.eventErr
	}
	if next.eventErr != nil {
		return nil, next.eventErr
	}
	oldKeys, err := s.eventWorkKeys(before.event, id)
	if err != nil {
		return nil, err
	}
	newKeys, err := s.eventWorkKeys(next.event, id)
	if err != nil {
		return nil, err
	}
	for _, key := range oldKeys {
		if key != "" && key != newKeys[0] && key != newKeys[1] && key != newKeys[2] {
			writes = append(writes, authoritykv.Write{Key: key, Delete: true})
		}
	}
	for _, key := range newKeys {
		if key != "" && key != oldKeys[0] && key != oldKeys[1] && key != oldKeys[2] {
			writes = append(writes, authoritykv.Write{Key: key, Data: eventWorkIndexV1})
		}
	}
	return writes, nil
}

// Cache on schema admission. Legacy handles compare the durable V5 fence's
// absence. When V5 activates, a stale handle fails even if a caller presents
// a valid identity newly attached by another Store.
func (s *Store) rememberEventWriterSchema(check authoritykv.Check, phase byte) {
	next := s.eventWriterMode(check, phase)
	for old := s.eventWriter.Load(); old == nil || old.version < next.version; old = s.eventWriter.Load() {
		if s.eventWriter.CompareAndSwap(old, &next) {
			return
		}
	}
}

// A rejected scalar transaction would otherwise retry forever when its
// cached epoch belongs to an older schema. Resolve only a known rejection.
func (s *Store) rejectedEventWrite(ctx context.Context, checks []authoritykv.Check) error {
	for _, check := range checks {
		if check.Key != s.eventDeadlineFenceKey() && check.Key != s.workSchemaKey() {
			continue
		}
		current, err := s.checkAt(ctx, check.Key)
		if err != nil {
			return err
		}
		if current.Revision != check.Revision {
			return errWorkSchemaChange
		}
	}
	return nil
}
