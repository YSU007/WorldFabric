package authority

import (
	"context"
	"encoding/json"
	"maps"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// HandoffBatchStart associates one captured authority record with its migration intent.
type HandoffBatchStart struct {
	Expected Record
	Request  Migration
}

// BeginBatch durably prepares a group of receipt-free motion handoffs between
// the same live members. Each entry has its own migration ID and advances
// position by one state and view version while preserving all timers.
func (s *Store) BeginBatch(ctx context.Context, actor mesh.Identity, entries []HandoffBatchStart) ([]Record, error) {
	if len(entries) == 0 || len(entries) > MaxHandoffBatch {
		return nil, ErrHandoffBatchLimit
	}
	if !validIdentity(actor) {
		return nil, ErrFenced
	}
	group := entries[0].Request
	keys := make([]string, 0, 3+2*len(entries))
	keys = append(keys, s.topologyKey(), s.memberKey(actor.Node), s.memberKey(group.Target.Node))
	seen := make(map[foundation.EntityID]struct{}, len(entries))
	for _, entry := range entries {
		id, move := entry.Expected.Authority.Entity, entry.Request
		if move.Key != nil || move.Effect != nil || move.Target != group.Target ||
			move.TargetCell != group.TargetCell || move.GeometryVersion != group.GeometryVersion {
			return nil, ErrConflict
		}
		if _, err := normalizeBeginRequest(actor, id, move); err != nil {
			return nil, err
		}
		if _, duplicate := seen[id]; duplicate {
			return nil, ErrConflict
		}
		seen[id] = struct{}{}
		keys = append(keys, s.recordKey(id), s.migrationKey(id, move.ID))
	}

	reads, err := s.readHandoffBatch(ctx, keys...)
	if err != nil {
		return nil, err
	}
	source, sourceCheck, err := s.readCurrentMember(ctx, reads.get, actor)
	if err != nil {
		return nil, asFenced(err)
	}
	target, targetCheck, err := s.readCurrentMember(ctx, reads.get, group.Target)
	if err != nil {
		return nil, asFenced(err)
	}
	if target.Cell != group.TargetCell {
		return nil, ErrConflict
	}
	topology, err := s.readTopology(ctx, reads.get)
	if err != nil {
		return nil, err
	}
	if topology.revision == 0 {
		return nil, ErrConflict
	}

	checks := make([]authoritykv.Check, 0, 3+2*len(entries))
	checks = append(checks, sourceCheck, targetCheck, s.topologyCheck(topology))
	writes := make([]authoritykv.Write, 0, 1+3*len(entries))
	writes = append(writes, authoritykv.Write{Key: s.migrationBarrierKey(), Data: []byte{1}})
	records := make([]Record, len(entries))
	changed := make([]int, 0, len(entries))
	now := time.Now().UTC()
	for i, entry := range entries {
		id, request := entry.Expected.Authority.Entity, entry.Request
		current, err := s.recordAt(ctx, reads.get, id)
		if err != nil {
			return nil, err
		}
		if !topology.allowsMigration(current, request) {
			return nil, ErrConflict
		}
		if old := current.Migration; old != nil && old.ID == request.ID {
			if old.Source != actor || entry.Expected.Fencing != old.SourceFencing {
				return nil, ErrFenced
			}
			if !sameIntent(*old, request) {
				return nil, ErrConflict
			}
			records[i] = current
			continue
		}
		if identity(current.Authority) != actor || current.Authority != entry.Expected.Authority ||
			current.Fencing != entry.Expected.Fencing || current.Authority.Cell != source.Cell {
			return nil, ErrFenced
		}
		if current.Revision != entry.Expected.Revision {
			return nil, ErrConflict
		}
		timers, err := migrationTimers(current, request)
		if err != nil {
			return nil, err
		}
		if !singleMotionStep(current.State, request.Destination) || !sameTimers(timers, current.Timers) {
			return nil, ErrConflict
		}
		migrationKey := s.migrationKey(id, request.ID)
		if _, found, err := reads.get(ctx, migrationKey); err != nil {
			return nil, err
		} else if found {
			return nil, ErrConflict
		}
		before := workTargets(current)
		move := preparingMigration(current, actor, request, timers, now)
		current.Migration = &move
		data, err := json.Marshal(current)
		if err != nil {
			return nil, err
		}
		checks = append(checks, s.recordCheck(current), authoritykv.Check{Key: migrationKey})
		writes = s.workUpdates(writes, before, current)
		writes = append(writes, authoritykv.Write{Key: migrationKey, Data: []byte{1}},
			authoritykv.Write{Key: s.recordKey(id), Data: data})
		records[i] = current
		changed = append(changed, i)
	}
	// A completed batch is idempotent. Never mix new writes with the replay
	// of a previous intent because that batch did not share a linearization.
	if len(changed) != 0 && len(changed) != len(entries) {
		return nil, ErrConflict
	}
	return s.writeHandoffBatch(ctx, checks, writes, records, changed)
}

func singleMotionStep(current, destination entity.Snapshot) bool {
	// migrationTimers has established that the destination versions are
	// monotonic and its ID and kind match the current record.
	return destination.Position != current.Position && destination.Velocity == current.Velocity &&
		destination.Version-current.Version == 1 && destination.ViewVersion-current.ViewVersion == 1 &&
		maps.EqualFunc(current.Components, destination.Components, equalComponent)
}
