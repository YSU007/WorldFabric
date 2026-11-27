package authority

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

var (
	ErrWorkIndexRequired = errors.New("authority namespace requires scoped_work_index")
	ErrWorkIndexSchema   = errors.New("invalid durable work index schema")
	ErrWorkIndexBackend  = errors.New("authority backend does not support scoped work reads")
)

const workIndexBatch = 24

var workIndexV1 = []byte{1}

type workRecipients [2]foundation.NodeID

// workTargets follows the durable tick's ownership and ready-target rules.
// Owner keys are attached to Node IDs so recovery after a restart still sees
// the old incarnation. Target incarnation checking stays on the canonical row.
func workTargets(r Record) workRecipients {
	if r.Deleted {
		return workRecipients{}
	}
	targets := workRecipients{r.Authority.Node}
	if m := r.Migration; m != nil && m.Target.Node != r.Authority.Node {
		switch m.Stage {
		case TargetReady, Committing, Recovering:
			targets[1] = m.Target.Node
		}
	}
	return targets
}

func (s *Store) workSchemaKey() string {
	return s.prefix + "work-schema"
}

func (s *Store) workPrefix(node foundation.NodeID) string {
	return s.prefix + "work/v1/" + part(string(node)) + "/"
}

func (s *Store) workKey(node foundation.NodeID, id foundation.EntityID) string {
	return s.workPrefix(node) + idPart(id)
}

func (s *Store) workUpdates(dst []authoritykv.Write, before workRecipients, after Record) []authoritykv.Write {
	id := after.Authority.Entity
	targets := workTargets(after)
	for _, node := range before {
		if node != "" && !slices.Contains(targets[:], node) {
			dst = append(dst, authoritykv.Write{Key: s.workKey(node, id), Delete: true})
		}
	}
	for _, node := range targets {
		if node != "" && !slices.Contains(before[:], node) {
			dst = append(dst, authoritykv.Write{Key: s.workKey(node, id), Data: workIndexV1})
		}
	}
	return dst
}

// WorkIndex is available once all canonical records have been indexed. A
// deployment upgrading from a version without this index must stop legacy
// writers before opening it. Such binaries cannot participate in new CASes.
type WorkIndex struct {
	store *Store
}

func (s *Store) EnsureWorkIndex(ctx context.Context) (*WorkIndex, error) {
	if _, ok := s.kv.(authoritykv.ScopedStore); !ok {
		return nil, ErrWorkIndexBackend
	}
	ready, err := s.workReady(ctx)
	if err != nil {
		return nil, err
	}
	if ready {
		return &WorkIndex{store: s}, nil
	}
	records, err := s.List(ctx)
	if err != nil {
		return nil, err
	}
	for batch := range slices.Chunk(records, workIndexBatch) {
		if err := s.fillWorkIndex(ctx, batch); err != nil {
			return nil, err
		}
	}
	key := s.workSchemaKey()
	ok, err := s.kv.Transact(ctx, []authoritykv.Check{{Key: key}}, []authoritykv.Write{{Key: key, Data: workIndexV1}})
	if ok && err == nil {
		return &WorkIndex{store: s}, nil
	}
	if err == nil || errors.Is(err, authoritykv.ErrResultUnknown) {
		if committed, readErr := s.workReady(ctx); readErr != nil {
			return nil, errors.Join(err, readErr)
		} else if committed {
			return &WorkIndex{store: s}, nil
		}
	}
	if err == nil {
		err = ErrConflict
	}
	return nil, err
}

func (s *Store) checkLegacyWorkMode(ctx context.Context) error {
	ready, err := s.workReady(ctx)
	if err != nil {
		return err
	}
	if ready {
		return ErrWorkIndexRequired
	}
	return nil
}

func (s *Store) workReady(ctx context.Context) (bool, error) {
	value, found, err := s.kv.Get(ctx, s.workSchemaKey())
	if err != nil || !found {
		return false, err
	}
	if !bytes.Equal(value.Data, workIndexV1) {
		return false, ErrWorkIndexSchema
	}
	return true, nil
}

func (s *Store) fillWorkIndex(ctx context.Context, rows []Record) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		checks := []authoritykv.Check{{Key: s.workSchemaKey()}}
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
		ready, err := s.workReady(ctx)
		if ready || err != nil {
			return err
		}
		if len(rows) > 1 {
			mid := len(rows) / 2
			if err := s.fillWorkIndex(ctx, rows[:mid]); err != nil {
				return err
			}
			return s.fillWorkIndex(ctx, rows[mid:])
		}
		r, err := s.Get(ctx, rows[0].Authority.Entity)
		if err != nil {
			return err
		}
		rows = []Record{r}
	}
}

// WorkSnapshot contains the exact candidate membership at Revision. A
// canonical row may describe a newer owner or migration after the index
// snapshot. Consumers still validate ownership and revisions on use.
type WorkSnapshot struct {
	Records  []Record
	Indexed  []foundation.EntityID
	Revision int64
}

func (w *WorkIndex) List(ctx context.Context, node foundation.NodeID, forMotion bool) (WorkSnapshot, error) {
	if !validName(string(node)) {
		return WorkSnapshot{}, ErrNoMember
	}
	s := w.store
	backend, ok := s.kv.(authoritykv.ScopedStore)
	if !ok {
		return WorkSnapshot{}, ErrWorkIndexBackend
	}
	prefix := s.workPrefix(node)
	values, revision, err := backend.ListRevision(ctx, prefix)
	if err != nil {
		return WorkSnapshot{}, err
	}
	result := WorkSnapshot{Revision: revision, Indexed: make([]foundation.EntityID, 0, len(values)), Records: make([]Record, 0, len(values))}
	for _, value := range values {
		raw, found := strings.CutPrefix(value.Key, prefix)
		id, err := strconv.ParseUint(raw, 16, 64)
		if !found || err != nil || id == 0 || raw != idPart(foundation.EntityID(id)) ||
			value.Revision < 1 || value.Revision > revision || !bytes.Equal(value.Data, workIndexV1) {
			return WorkSnapshot{}, ErrWorkIndexSchema
		}
		result.Indexed = append(result.Indexed, foundation.EntityID(id))
	}
	slices.Sort(result.Indexed)
	for chunk := range slices.Chunk(result.Indexed, authoritykv.MaxReadBatch) {
		keys := make([]string, len(chunk))
		for i, id := range chunk {
			keys[i] = s.recordKey(id)
		}
		rows, err := readWorkRows(ctx, backend, keys)
		if err != nil {
			return WorkSnapshot{}, err
		}
		if len(rows) != len(chunk) {
			// Canonical rows are never physically deleted by the engine.
			return WorkSnapshot{}, ErrWorkIndexSchema
		}
		for i, value := range rows {
			record, err := decodeRecord(value)
			if err != nil {
				return WorkSnapshot{}, err
			}
			if record.Authority.Entity != chunk[i] || value.Key != keys[i] {
				return WorkSnapshot{}, ErrWorkIndexSchema
			}
			if forMotion && !record.Deleted && record.Authority.Node == node && record.State.Velocity != (foundation.Vec2{}) {
				record.tickBase = &tickBase{store: s, value: value}
			}
			result.Records = append(result.Records, record)
		}
	}
	return result, nil
}

func readWorkRows(ctx context.Context, backend authoritykv.ScopedStore, keys []string) ([]authoritykv.Value, error) {
	rows, err := backend.GetMany(ctx, keys)
	if !errors.Is(err, authoritykv.ErrReadLimit) || len(keys) < 2 {
		return rows, err
	}
	mid := len(keys) / 2
	left, err := readWorkRows(ctx, backend, keys[:mid])
	if err != nil {
		return nil, err
	}
	right, err := readWorkRows(ctx, backend, keys[mid:])
	if err != nil {
		return nil, err
	}
	return append(left, right...), nil
}
