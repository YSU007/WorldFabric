package authority

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/protocol/mesh"
)

func (s *Store) geometryStep(ctx context.Context, change geometryTransition, revision int64) (mesh.Topology, bool, error) {
	live, err := s.topologyAt(ctx)
	if err != nil {
		return mesh.Topology{}, false, err
	}
	if live.admission == nil || live.admission.ChangeID != change.Request.ID ||
		live.Version != change.Request.ExpectedVersion {
		return mesh.Topology{}, false, errGeometryRetry
	}
	layout, err := geometryTargetLayout(live.Topology, change)
	if err != nil {
		return mesh.Topology{}, false, err
	}
	frozen := layout.frozen
	if change.Phase == geometryDrain {
		frozen = nil
	}
	if !slices.Equal(live.admission.FrozenCells, frozen) {
		return mesh.Topology{}, false, errGeometryRetry
	}
	checks := []authoritykv.Check{s.topologyCheck(live), {Key: s.geometryKey(), Revision: revision}}
	if change.Phase == geometryDrain {
		return mesh.Topology{}, false, s.drainGeometryPage(ctx, live, layout, checks, change)
	}

	members, memberChecks, err := s.geometryMembers(ctx, layout.targets)
	if err != nil {
		return mesh.Topology{}, false, err
	}
	checks = append(checks, memberChecks...)
	if change.Scoped {
		schema, mode, err := s.workSchema(ctx)
		if err != nil {
			return mesh.Topology{}, false, err
		}
		if !deployedWorkSchema(mode) {
			return mesh.Topology{}, false, ErrWorkIndexUpgrade
		}
		checks = append(checks, schema)
	}
	if !slices.Equal(change.Targets, members) {
		// A new target incarnation invalidates the old preflight's record
		// sizes and the placement already prepared for that incarnation.
		change.Targets = members
		change.Phase = geometryPreflight
		change.Scope, change.Cursor, change.Complete = 0, "", false
		return mesh.Topology{}, false, s.writeGeometryProgress(ctx, checks, nil, change)
	}
	if change.Complete {
		return s.publishGeometry(ctx, layout, checks, change)
	}
	return mesh.Topology{}, false, s.scanGeometryPage(ctx, live, layout, checks, change)
}

func (s *Store) drainGeometryPage(ctx context.Context, live topologySnapshot, layout geometryLayout, checks []authoritykv.Check, change geometryTransition) error {
	rows, more, err := s.readRecordPage(ctx, "", change.Cursor, standbyPageSize, nil, nil)
	if err != nil {
		return err
	}
	// After admission closes, a canonical entity can only leave the
	// pending set. Tombstones keep keys stable across page reads.
	for _, row := range rows {
		r, err := s.decodeTopologyRecord(row.value)
		if err != nil {
			return err
		}
		if !r.Deleted && inProgress(r.Migration) {
			canDrain, err := s.canDrainGeometryHandoff(ctx, *r.Migration)
			if err != nil {
				return err
			}
			if !canDrain {
				return errGeometryDrainLost
			}
			return ErrFrozen
		}
	}
	if more {
		change.Cursor = rows[len(rows)-1].cursor
		return s.writeGeometryProgress(ctx, checks, nil, change)
	}
	members, memberChecks, err := s.geometryMembers(ctx, layout.targets)
	if err != nil {
		return err
	}
	frozen, err := s.geometryAdmission(live.Topology, &topologyAdmission{ChangeID: change.Request.ID, FrozenCells: layout.frozen})
	if err != nil {
		return err
	}
	change.Phase = geometryPreflight
	change.Scope, change.Cursor = 0, ""
	change.Targets = members
	checks = append(checks, memberChecks...)
	return s.writeGeometryProgress(ctx, checks, []authoritykv.Write{frozen}, change)
}

func (s *Store) canDrainGeometryHandoff(ctx context.Context, move Migration) (bool, error) {
	// An attached source can advance the migration or invalidate it during
	// its incarnation recovery. With no source, only an authenticated Ready
	// destination can finish via the ordinary lost-source recovery path.
	reads := exactRead{kv: s.kv}
	sourceKey, targetKey := s.memberKey(move.Source.Node), s.memberKey(move.Target.Node)
	leaseKey := s.leasedMemberKey(move.Source.Node)
	if err := reads.load(ctx, sourceKey, targetKey, leaseKey); err != nil {
		return false, err
	}
	_, source, err := reads.get(ctx, sourceKey)
	if err != nil || source {
		return source, err
	}
	if phase(move.Stage) < phase(TargetReady) {
		return false, nil
	}
	target, _, err := s.readMemberValue(ctx, reads.get, move.Target.Node)
	if err != nil || memberIdentity(target) != move.Target || target.Cell != move.TargetCell {
		return false, err
	}
	lease, found, err := reads.get(ctx, leaseKey)
	return found && string(lease.Data) == move.Source.Incarnation, err
}

func (s *Store) longestGeometryCursor(change geometryTransition, layout geometryLayout) string {
	prefix := s.prefix + "records/"
	if change.Scoped {
		for _, node := range layout.nodes {
			if candidate := s.workPrefix(node); len(candidate) > len(prefix) {
				prefix = candidate
			}
		}
	}
	return prefix + idPart(foundation.EntityID(math.MaxUint64))
}

func (s *Store) scanGeometryPage(ctx context.Context, live topologySnapshot, layout geometryLayout, base []authoritykv.Check, change geometryTransition) error {
	var node foundation.NodeID
	if change.Scoped && change.Scope < len(layout.nodes) {
		node = layout.nodes[change.Scope]
	}
	var rows []recordPageRow
	var more bool
	var err error
	if !change.Scoped || node != "" {
		rows, more, err = s.readRecordPage(ctx, node, change.Cursor, standbyPageSize, nil, nil)
		if err != nil {
			return err
		}
	}
	for {
		err := s.commitGeometryPage(ctx, live, layout, base, change, rows, more)
		if !errors.Is(err, ErrTopologyLimit) || len(rows) < 2 || change.Phase == geometryPreflight {
			return err
		}
		rows, more = rows[:len(rows)/2], true
	}
}

func (s *Store) commitGeometryPage(ctx context.Context, live topologySnapshot, layout geometryLayout,
	base []authoritykv.Check, change geometryTransition, rows []recordPageRow, more bool,
) error {
	advanced := change
	if len(rows) > 0 {
		advanced.Cursor = rows[len(rows)-1].cursor
	}
	if !more {
		advanced.Scope++
		advanced.Cursor = ""
		if !change.Scoped || advanced.Scope >= len(layout.nodes) {
			if advanced.Phase == geometryPreflight {
				advanced.Phase = geometryStage
				advanced.Scope = 0
			} else {
				advanced.Complete = true
			}
		}
	}
	checks := append([]authoritykv.Check(nil), base...)
	var writes []authoritykv.Write
	for _, row := range rows {
		r, err := s.decodeTopologyRecord(row.value)
		if err != nil {
			return err
		}
		if r.Deleted || !slices.Contains(layout.frozen, r.Authority.Cell) {
			continue
		}
		member, moved, err := geometryDestination(live, layout, change.Targets, r)
		if err != nil {
			if change.Phase == geometryPreflight {
				return errors.Join(errGeometryPreflight, err)
			}
			return err
		}
		if !moved {
			continue
		}
		if change.Phase == geometryPreflight && !change.Written && r.Authority.Epoch >= math.MaxUint64-1 {
			return errors.Join(errGeometryPreflight, fmt.Errorf("%w: entity %d has no epoch available for a target restart", ErrConflict, r.Authority.Entity))
		}
		check := s.recordCheck(r)
		before := workTargets(r)
		r.Authority = assign(r.Authority.Entity, r.Authority.Epoch+1, member)
		r.Fencing, err = newFence()
		if err != nil {
			return err
		}
		raw, err := json.Marshal(r)
		if err != nil {
			return err
		}
		if change.Phase == geometryPreflight {
			if err := s.geometryRowBudget(ctx, base, advanced, layout, before, r, check, raw); err != nil {
				return err
			}
			continue
		}
		checks = append(checks, check)
		writes, err = s.appendCanonicalWork(ctx, &checks, writes, before, r)
		if err != nil {
			return err
		}
		writes = append(writes, authoritykv.Write{Key: row.value.Key, Data: raw})
		advanced.Written = true
		if advanced.Processed == math.MaxUint64 {
			return ErrConflict
		}
		advanced.Processed++
	}
	progress, err := s.geometryWrite(advanced)
	if err != nil {
		return err
	}
	singleRecord := len(rows) == 1 && len(writes) != 0
	ok, err := s.commitTopologyPage(ctx, checks, append(writes, progress), singleRecord)
	if err == nil && !ok {
		return errGeometryRetry
	}
	return err
}

func (s *Store) geometryRowBudget(ctx context.Context, base []authoritykv.Check, change geometryTransition, layout geometryLayout,
	before workRecipients, r Record, check authoritykv.Check, raw []byte,
) error {
	change.Phase = geometryStage
	change.Scope = len(layout.nodes)
	change.Cursor = s.longestGeometryCursor(change, layout)
	change.Written, change.Complete = true, true
	change.Processed = math.MaxUint64
	progress, err := s.geometryWrite(change)
	if err != nil {
		return err
	}
	checks := append(slices.Clone(base), check)
	writes, err := s.appendCanonicalWork(ctx, &checks, nil, before, r)
	if err != nil {
		return err
	}
	writes = append(writes, authoritykv.Write{Key: check.Key, Data: raw}, progress)
	err = topologyBudget(checks, writes)
	if err == nil || len(checks)+len(writes) > maxTopologyOperations {
		return err
	}
	// The base checks require the current positive plan revision. Requiring
	// absence too makes this exact payload a non-mutating backend size probe.
	checks = append(checks, authoritykv.Check{Key: s.geometryKey()})
	ok, err := s.transact(ctx, checks, writes)
	if ok {
		return fmt.Errorf("%w: incompatible transaction comparison result", authoritykv.ErrUnavailable)
	}
	if errors.Is(err, authoritykv.ErrRejected) {
		return errors.Join(ErrTopologyLimit, err)
	}
	return err
}

func (s *Store) decodeTopologyRecord(value authoritykv.Value) (Record, error) {
	r, err := decodeRecord(value)
	if err != nil {
		return Record{}, err
	}
	if value.Key != s.recordKey(r.Authority.Entity) {
		return Record{}, ErrConflict
	}
	return r, nil
}

func geometryDestination(live topologySnapshot, layout geometryLayout, members []mesh.Member, r Record) (mesh.Member, bool, error) {
	if inProgress(r.Migration) {
		return mesh.Member{}, false, ErrFrozen
	}
	cell, found := layout.partition.Locate(r.State.Position)
	if !found {
		return mesh.Member{}, false, ErrConflict
	}
	index := slices.IndexFunc(layout.targets, func(assignment mesh.Assignment) bool { return assignment.Cell == cell })
	if index < 0 || index >= len(members) {
		return mesh.Member{}, false, ErrConflict
	}
	member := members[index]
	if !live.allows(r.Authority.Node, r.Authority.Cell, r.State.Position) {
		prepared := r.Authority.Cell == cell &&
			(r.Authority.Node == member.Node || slices.Contains(layout.previous[cell], r.Authority.Node))
		if !prepared {
			return mesh.Member{}, false, ErrConflict
		}
	}
	if r.Authority == assign(r.Authority.Entity, r.Authority.Epoch, member) {
		return mesh.Member{}, false, nil
	}
	if r.Authority.Epoch == math.MaxUint64 {
		return mesh.Member{}, false, ErrConflict
	}
	return member, true, nil
}

func (s *Store) publishGeometry(ctx context.Context, layout geometryLayout, checks []authoritykv.Check,
	change geometryTransition,
) (mesh.Topology, bool, error) {
	if change.Phase != geometryStage {
		return mesh.Topology{}, false, fmt.Errorf("%w: topology was not staged", ErrConflict)
	}
	layout.next.ChangedAt = time.Now().UTC()
	writes, err := s.geometryPublication(change, layout.next)
	if err != nil {
		return mesh.Topology{}, false, err
	}
	checks = append(checks, authoritykv.Check{Key: s.topologyReceiptKey(change.Request.ID)})
	applied, err := s.commitGeometryPublication(ctx, checks, writes, layout.next,
		runtimeevents.GeometryPublication{PreviousVersion: change.Request.ExpectedVersion, RecordWrites: change.Processed})
	if err == nil {
		if applied {
			return layout.next, true, nil
		}
		err = errGeometryRetry
	}
	if errors.Is(err, errGeometryRetry) || errors.Is(err, authoritykv.ErrResultUnknown) {
		top, found, readErr := s.replayTopology(ctx, change.Request, "")
		if found {
			return top, readErr == nil, readErr
		}
		if readErr != nil {
			return mesh.Topology{}, false, errors.Join(err, readErr)
		}
	}
	return mesh.Topology{}, false, err
}
