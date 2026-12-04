package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

const standbyPageSize = 16

// A simple owner change requires four logical operations per record. Leave
// room for the control checks, scope stamps and durable progress under the
// topology budget. Pages with migrations or timers can still split.
const standbyScopedPageSize = 20

// Compact pages budget the translated compare and write lists separately.
// Thirty row keys, even with a page and guard for every key, fit an exact read.
const standbyCompactPageSize = 30

type standbyScan uint8

const (
	standbyScanLegacy standbyScan = iota
	standbyScanTarget
	standbyScanSource
	standbyScanPrevious
)

// standbyRecovery retains the original change ID and the records already
// checked for a specific target incarnation. The old layout stays published
// until the complete scan has been committed.
type standbyRecovery struct {
	Plan              mesh.TopologyPlan   `json:"plan"`
	Failed            foundation.NodeID   `json:"failed"`
	Cell              foundation.CellID   `json:"cell"`
	SourceIncarnation string              `json:"source_incarnation"`
	SourceLease       int64               `json:"source_lease_revision"`
	Target            mesh.Identity       `json:"target"`
	TopologyRevision  int64               `json:"topology_revision"`
	PreviousTargets   []foundation.NodeID `json:"previous_targets,omitempty"`
	PreviousIndex     int                 `json:"previous_index,omitempty"`
	Scan              standbyScan         `json:"scan,omitempty"`
	After             string              `json:"after,omitempty"`
	Scanned           bool                `json:"scanned,omitempty"`
	EarlyFence        *standbyProbeFence  `json:"early_fence,omitempty"`
}

func (s *Store) standbyRecoveryKey() string { return s.prefix + "standby-recovery" }

func (s *Store) standbyFenceKey(node foundation.NodeID) string {
	return s.prefix + "standby-fences/" + part(string(node))
}

func (s *Store) readStandbyRecovery(ctx context.Context, get readKey) (standbyRecovery, int64, error) {
	var recovery standbyRecovery
	row, found, err := get(ctx, s.standbyRecoveryKey())
	if err != nil || !found {
		return recovery, 0, err
	}
	if err := json.Unmarshal(row.Data, &recovery); err != nil {
		return recovery, 0, fmt.Errorf("decode standby recovery: %w", err)
	}
	if !validName(recovery.Plan.ID) || recovery.Plan.ExpectedVersion == 0 || !validName(string(recovery.Failed)) ||
		!validName(string(recovery.Cell)) || !validName(recovery.SourceIncarnation) || !validIdentity(recovery.Target) ||
		recovery.SourceLease < 1 || recovery.TopologyRevision < 1 || recovery.Scan > standbyScanPrevious ||
		recovery.PreviousIndex < 0 ||
		(recovery.Scan == standbyScanPrevious && recovery.PreviousIndex >= len(recovery.PreviousTargets)) ||
		(recovery.EarlyFence != nil && (recovery.EarlyFence.Incarnation != recovery.SourceIncarnation ||
			recovery.EarlyFence.Revision != recovery.SourceLease || recovery.EarlyFence.Cluster == 0 || recovery.EarlyFence.LeaseID == 0)) ||
		(recovery.After != "" && !strings.HasPrefix(recovery.After, s.standbyScanPrefix(recovery))) {
		return standbyRecovery{}, 0, ErrConflict
	}
	return recovery, row.Revision, nil
}

func (s *Store) standbyRecoveryWrite(recovery standbyRecovery) (authoritykv.Write, error) {
	raw, err := json.Marshal(recovery)
	return authoritykv.Write{Key: s.standbyRecoveryKey(), Data: raw}, err
}

func (s *Store) runStandbyRecovery(ctx context.Context, plan mesh.TopologyPlan, failed foundation.NodeID, target mesh.Identity,
	source *LeasedMemberObservation,
) (_ mesh.Topology, resultErr error) {
	if !validName(plan.ID) || plan.ExpectedVersion == 0 || plan.ExpectedVersion == math.MaxUint64 ||
		!topologyNamesValid(plan.Assignments) || !validName(string(failed)) || !validIdentity(target) || failed == target.Node {
		return mesh.Topology{}, ErrConflict
	}
	ordered := mesh.Topology{Assignments: plan.Assignments}
	canonicalTopology(&ordered)
	plan.Assignments = ordered.Assignments
	timing := standbyTiming{started: time.Now()}
	defer func() { timing.log(failed, target.Node, resultErr) }()
	prior, found, err := s.replayTopology(ctx, plan, failed)
	timing.control += time.Since(timing.started)
	if err != nil || found {
		return prior, err
	}
	for {
		controlStart := time.Now()
		if err := ctx.Err(); err != nil {
			return mesh.Topology{}, err
		}
		reads, err := s.standbyControlRead(ctx, source, s.standbyRecoveryKey(), s.standbyFenceKey(failed),
			s.memberKey(target.Node), s.topologyKey(), s.workSchemaKey())
		if err != nil {
			return mesh.Topology{}, err
		}
		recovery, revision, err := s.readStandbyRecovery(ctx, reads.get)
		if err != nil {
			return mesh.Topology{}, err
		}
		if revision == 0 {
			timing.control += time.Since(controlStart)
			started := time.Now()
			err := s.prepareStandbyRecovery(ctx, plan, failed, target, source)
			timing.reserve += time.Since(started)
			if err != nil {
				if errors.Is(err, ErrConflict) || errors.Is(err, authoritykv.ErrResultUnknown) {
					if prior, found, readErr := s.replayTopology(ctx, plan, failed); found {
						return prior, readErr
					}
				}
				return mesh.Topology{}, err
			}
			continue
		}
		if recovery.Failed != failed || recovery.Plan.ExpectedVersion != plan.ExpectedVersion ||
			(recovery.Target.Node == target.Node && !slices.Equal(recovery.Plan.Assignments, plan.Assignments)) {
			return mesh.Topology{}, ErrFrozen
		}
		if source != nil && (recovery.SourceIncarnation != source.boundMember.Incarnation || recovery.SourceLease != source.leaseRevision ||
			(recovery.EarlyFence != nil && *recovery.EarlyFence != source.fence())) {
			return mesh.Topology{}, ErrFenced
		}
		live, member, checks, err := s.standbyStepState(ctx, reads.get, recovery, revision, target)
		timing.control += time.Since(controlStart)
		if err != nil {
			return mesh.Topology{}, err
		}
		switch {
		case recovery.Target != target:
			started := time.Now()
			if recovery.Target.Node != target.Node {
				absent, err := s.standbyRetarget(ctx, live, &recovery, plan, target.Node)
				if err != nil {
					return mesh.Topology{}, err
				}
				checks = append(checks, absent)
			}
			// The plan retains its initial ChangeID across replacements.
			recovery.Target = target
			recovery.After = ""
			recovery.PreviousIndex = 0
			recovery.Scanned = false
			if recovery.Scan != standbyScanLegacy {
				recovery.Scan = standbyScanTarget
			}
			err := s.writeStandbyProgress(ctx, checks, nil, recovery)
			timing.retarget += time.Since(started)
			if err != nil {
				return mesh.Topology{}, err
			}
		case recovery.Scanned:
			return s.publishStandbyRecovery(ctx, live, recovery, checks, &timing)
		default:
			for {
				scan := s.scanStandbyPage
				// Require the compact etcd backend with durable write acknowledgements.
				if recovery.Scan == standbyScanSource && s.motionPages != nil {
					if _, ok := s.motionPages.raw.(*authoritykv.Etcd); ok {
						scan = s.scanStandbyWindow
					}
				}
				committedRevision, err := scan(ctx, live, member, &recovery, checks, &timing)
				if err != nil {
					return mesh.Topology{}, err
				}
				if committedRevision == 0 {
					break // Re-read durable progress on stores without a supported acknowledgement.
				}
				// standbyStepState puts the progress comparison first. Every other
				// fence stays in the next transaction, including at publication.
				if committedRevision <= checks[0].Revision {
					return mesh.Topology{}, authoritykv.ErrResultUnknown
				}
				checks[0].Revision = committedRevision
				if recovery.Scanned {
					return s.publishStandbyRecovery(ctx, live, recovery, checks, &timing)
				}
			}
		}
	}
}

func (s *Store) standbyRetarget(ctx context.Context, live topologySnapshot, recovery *standbyRecovery,
	plan mesh.TopologyPlan, target foundation.NodeID,
) (authoritykv.Check, error) {
	proposed := standbyLayout(live, plan)
	if err := s.checkStandbyPolicy(live.Topology, proposed); err != nil {
		return authoritykv.Check{}, err
	}
	cell, err := standbyCell(live.Topology, proposed, recovery.Failed, target)
	if err != nil || cell != recovery.Cell {
		return authoritykv.Check{}, ErrConflict
	}
	if _, err := proposed.Layout(); err != nil {
		return authoritykv.Check{}, fmt.Errorf("%w: %w", ErrConflict, err)
	}
	previous := recovery.Target.Node
	absent, err := s.checkAt(ctx, s.memberKey(previous))
	if err != nil {
		return authoritykv.Check{}, err
	}
	if absent.Revision != 0 {
		return authoritykv.Check{}, ErrFrozen
	}
	// The replacement can itself be a former candidate. Move it out
	// of the history so it is read only in the current target scope.
	recovery.PreviousTargets = slices.DeleteFunc(recovery.PreviousTargets, func(id foundation.NodeID) bool {
		return id == target
	})
	recovery.PreviousTargets = append(recovery.PreviousTargets, previous)
	recovery.Plan.Assignments = plan.Assignments
	return absent, nil
}

func standbyLayout(live topologySnapshot, plan mesh.TopologyPlan) mesh.Topology {
	return mesh.Topology{
		Version: plan.ExpectedVersion + 1, GeometryVersion: live.EffectiveGeometryVersion(),
		Bounds: live.Bounds, Assignments: plan.Assignments, ChangeID: plan.ID, MotionBarriers: live.MotionBarriers,
		StickyOwnership: live.StickyOwnership,
	}
}

func (s *Store) prepareStandbyRecovery(ctx context.Context, plan mesh.TopologyPlan, failed foundation.NodeID, target mesh.Identity,
	source *LeasedMemberObservation,
) error {
	live, err := s.topologyAt(ctx)
	if err != nil {
		return err
	}
	if live.revision == 0 || live.Version != plan.ExpectedVersion {
		return ErrConflict
	}
	if live.admission != nil {
		return ErrFrozen
	}
	proposed := standbyLayout(live, plan)
	if err := s.checkStandbyPolicy(live.Topology, proposed); err != nil {
		return err
	}
	if _, err := proposed.Layout(); err != nil {
		return fmt.Errorf("%w: %w", ErrConflict, err)
	}
	cell, err := standbyCell(live.Topology, proposed, failed, target.Node)
	if err != nil {
		return err
	}
	sourceKey, leaseKey, targetKey := s.memberKey(failed), s.leasedMemberKey(failed), s.memberKey(target.Node)
	keys := []string{sourceKey, leaseKey, targetKey}
	if s.hasStickyGeometryStandby() {
		keys = append(keys, s.stickyOffloadKey(), s.geometryKey())
	}
	reads, err := s.standbyControlRead(ctx, source, keys...)
	if err != nil {
		return err
	}
	sourceValue, present, err := reads.get(ctx, sourceKey)
	if err != nil {
		return err
	}
	sourceLease, found, err := reads.get(ctx, leaseKey)
	if err != nil {
		return err
	}
	if !found || !validName(string(sourceLease.Data)) || (source == nil && present) {
		return ErrConflict
	}
	if source != nil && (source.boundMember.Cell != cell || sourceLease.Revision != source.leaseRevision || sourceLease.LeaseID != 0 ||
		string(sourceLease.Data) != source.boundMember.Incarnation ||
		(present && (sourceValue.Revision != source.revision || sourceValue.LeaseID != source.leaseID || string(sourceValue.Data) != source.value))) {
		return ErrFenced
	}
	member, memberValue, err := s.standbyMember(ctx, reads.get, target)
	if err != nil {
		return err
	}
	if cell != member.Cell {
		return ErrFenced
	}
	schema, phase, err := s.workSchema(ctx)
	if err != nil {
		return err
	}
	if rebuildingWorkSchema(phase) {
		return ErrWorkIndexUpgrade
	}
	recovery := standbyRecovery{Plan: plan, Failed: failed, Cell: cell,
		SourceIncarnation: string(sourceLease.Data), SourceLease: sourceLease.Revision,
		Target: target, TopologyRevision: live.revision}
	if present {
		fence := source.fence()
		recovery.EarlyFence = &fence
	}
	if phase != 0 {
		recovery.Scan = standbyScanTarget
	}
	progress, err := s.standbyRecoveryWrite(recovery)
	if err != nil {
		return err
	}
	fence := s.standbyFenceKey(failed)
	checks := []authoritykv.Check{
		s.topologyCheck(live), {Key: s.standbyRecoveryKey()}, {Key: fence}, {Key: s.topologyReceiptKey(plan.ID)},
		{Key: sourceKey, Revision: sourceValue.Revision}, {Key: leaseKey, Revision: sourceLease.Revision}, {Key: targetKey, Revision: memberValue.Revision}, schema,
	}
	if s.hasStickyGeometryStandby() {
		// Reserving blocks new offloads. A pre-existing offload still
		// has to settle or be aborted by the failed source's page.
		slot, _, err := reads.get(ctx, s.stickyOffloadKey())
		if err != nil {
			return err
		}
		if _, staged, err := reads.get(ctx, s.geometryKey()); err != nil {
			return err
		} else if staged {
			return ErrFrozen
		}
		checks = append(checks, authoritykv.Check{Key: s.stickyOffloadKey(), Revision: slot.Revision},
			authoritykv.Check{Key: s.geometryKey()})
	}
	writes := []authoritykv.Write{progress, {Key: fence, Data: []byte(plan.ID)}}
	if present {
		writes = append(writes, authoritykv.Write{Key: sourceKey, Delete: true})
	}
	return s.commitStandby(ctx, checks, writes)
}

func (s *Store) standbyMember(ctx context.Context, get readKey, actor mesh.Identity) (mesh.Member, authoritykv.Value, error) {
	member, value, err := s.readMemberValue(ctx, get, actor.Node)
	if err == nil && (memberIdentity(member) != actor || value.LeaseID == 0) {
		err = ErrNoMember
	}
	return member, value, err
}

func (s *Store) standbyStepState(ctx context.Context, get readKey, recovery standbyRecovery, revision int64, target mesh.Identity) (
	topologySnapshot, mesh.Member, []authoritykv.Check, error,
) {
	fenceKey, targetKey := s.standbyFenceKey(recovery.Failed), s.memberKey(target.Node)
	live, err := s.readTopology(ctx, get)
	if err != nil {
		return topologySnapshot{}, mesh.Member{}, nil, err
	}
	if live.revision != recovery.TopologyRevision || live.Version != recovery.Plan.ExpectedVersion {
		return topologySnapshot{}, mesh.Member{}, nil, ErrConflict
	}
	if err := s.checkStandbyPolicy(live.Topology, standbyLayout(live, recovery.Plan)); err != nil {
		return topologySnapshot{}, mesh.Member{}, nil, err
	}
	member, value, err := s.standbyMember(ctx, get, target)
	if err != nil {
		return topologySnapshot{}, mesh.Member{}, nil, err
	}
	if member.Cell != recovery.Cell {
		return topologySnapshot{}, mesh.Member{}, nil, ErrFenced
	}
	fence, found, err := get(ctx, fenceKey)
	if err != nil {
		return topologySnapshot{}, mesh.Member{}, nil, err
	}
	if !found || string(fence.Data) != recovery.Plan.ID {
		return topologySnapshot{}, mesh.Member{}, nil, ErrFenced
	}
	checks := []authoritykv.Check{
		{Key: s.standbyRecoveryKey(), Revision: revision},
		s.topologyCheck(live),
		{Key: fenceKey, Revision: fence.Revision},
		{Key: s.memberKey(recovery.Failed)},
		{Key: s.leasedMemberKey(recovery.Failed), Revision: recovery.SourceLease},
		{Key: targetKey, Revision: value.Revision},
	}
	if s.hasStickyGeometryStandby() {
		checks = append(checks, authoritykv.Check{Key: s.geometryKey()})
	}
	if recovery.Scan != standbyScanLegacy {
		schema, phase, err := s.readWorkSchema(ctx, get)
		if err != nil {
			return topologySnapshot{}, mesh.Member{}, nil, err
		}
		if !deployedWorkSchema(phase) {
			return topologySnapshot{}, mesh.Member{}, nil, ErrWorkIndexUpgrade
		}
		checks = append(checks, schema)
	}
	return live, member, checks, nil
}

func (s *Store) scanStandbyPage(ctx context.Context, live topologySnapshot, member mesh.Member,
	recovery *standbyRecovery, base []authoritykv.Check, timing *standbyTiming,
) (int64, error) {
	var proofs map[string]motionRecordValue
	if s.motionPages != nil && recovery.Scan != standbyScanLegacy {
		proofs = make(map[string]motionRecordValue, standbyCompactPageSize)
	}
	rows, more, err := s.standbyPage(ctx, *recovery, proofs, timing)
	if err != nil {
		return 0, err
	}
	for {
		started := time.Now()
		revision, err := s.stageStandbyPage(ctx, live, member, recovery, base, rows, more, proofs, timing)
		if timing != nil {
			timing.stage += time.Since(started)
			timing.stageAttempts++
		}
		// Storage can reject a compact page after translating logical
		// writes into physical base, work and cohort guard mutations.
		if len(rows) < 2 || errors.Is(err, authoritykv.ErrResultUnknown) ||
			(!errors.Is(err, ErrTopologyLimit) && !errors.Is(err, authoritykv.ErrTransactionLimit)) {
			return revision, err
		}
		if timing != nil {
			timing.budgetSplits++
		}
		rows, more = rows[:len(rows)/2], true
	}
}

func (s *Store) standbyScanPrefix(recovery standbyRecovery) string {
	switch recovery.Scan {
	case standbyScanTarget:
		return s.workPrefix(recovery.Target.Node)
	case standbyScanSource:
		return s.workPrefix(recovery.Failed)
	case standbyScanPrevious:
		return s.workPrefix(recovery.PreviousTargets[recovery.PreviousIndex])
	default:
		return s.prefix + "records/"
	}
}

type recordPageRow struct {
	cursor string
	value  authoritykv.Value
}

func (s *Store) standbyPage(ctx context.Context, recovery standbyRecovery, proofs map[string]motionRecordValue, timing *standbyTiming) ([]recordPageRow, bool, error) {
	var node foundation.NodeID
	switch recovery.Scan {
	case standbyScanTarget:
		node = recovery.Target.Node
	case standbyScanPrevious:
		node = recovery.PreviousTargets[recovery.PreviousIndex]
	case standbyScanSource:
		node = recovery.Failed
	}
	pageSize := standbyPageSize
	if node != "" {
		pageSize = standbyScopedPageSize
		if proofs != nil {
			pageSize = standbyCompactPageSize
		}
	}
	return s.readRecordPage(ctx, node, recovery.After, pageSize, proofs, timing)
}

func (s *Store) readRecordPage(ctx context.Context, node foundation.NodeID, after string, pageSize int,
	proofs map[string]motionRecordValue, timing *standbyTiming,
) ([]recordPageRow, bool, error) {
	prefix := s.prefix + "records/"
	if node != "" {
		prefix = s.workPrefix(node)
	}
	markerStart := time.Now()
	values, more, err := authoritykv.ReadPage(ctx, s.kv, prefix, after, pageSize)
	if timing != nil {
		timing.markers += time.Since(markerStart)
		timing.markerReads++
	}
	if err != nil {
		return nil, false, err
	}
	if node == "" {
		rows := make([]recordPageRow, 0, len(values))
		for _, value := range values {
			rows = append(rows, recordPageRow{cursor: value.Key, value: value})
		}
		return rows, more, nil
	}
	if timing != nil && len(values) != 0 {
		started := time.Now()
		timing.recordReads++
		defer func() { timing.records += time.Since(started) }()
	}
	rows, err := s.readStandbyMarkers(ctx, node, values, proofs)
	return rows, more, err
}

func (s *Store) readStandbyMarkers(ctx context.Context, node foundation.NodeID, values []authoritykv.Value,
	proofs map[string]motionRecordValue,
) ([]recordPageRow, error) {
	prefix := s.workPrefix(node)
	rows := make([]recordPageRow, 0, len(values))
	keys := make([]string, 0, len(values))
	for _, value := range values {
		raw, found := strings.CutPrefix(value.Key, prefix)
		id, err := strconv.ParseUint(raw, 16, 64)
		if !found || err != nil || id == 0 || raw != idPart(foundation.EntityID(id)) || !bytes.Equal(value.Data, workIndexV1) {
			return nil, ErrWorkIndexSchema
		}
		keys = append(keys, s.recordKey(foundation.EntityID(id)))
	}
	if proofs != nil && len(keys) != 0 {
		pages := s.motionPages
		canonical, err := pages.readWorkRows(ctx, node, keys, proofs, pages.raw.GetMany, nil)
		if err == nil {
			if len(canonical) != len(keys) || len(proofs) != len(keys) {
				return nil, ErrWorkIndexSchema
			}
			for i, value := range canonical {
				if value.Key != keys[i] {
					return nil, ErrWorkIndexSchema
				}
				rows = append(rows, recordPageRow{cursor: values[i].Key, value: value})
			}
			return rows, nil
		}
		if !errors.Is(err, authoritykv.ErrReadLimit) {
			return nil, err
		}
	}
	reads := exactRead{kv: s.kv}
	if err := reads.load(ctx, keys...); err != nil {
		return nil, err
	}
	for i, key := range keys {
		value, found, err := reads.get(ctx, key)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, ErrWorkIndexSchema
		}
		rows = append(rows, recordPageRow{cursor: values[i].Key, value: value})
	}
	return rows, nil
}

func (s *Store) stageStandbyPage(ctx context.Context, live topologySnapshot, member mesh.Member, progress *standbyRecovery,
	base []authoritykv.Check, rows []recordPageRow, more bool, proofs map[string]motionRecordValue, timing *standbyTiming,
) (int64, error) {
	recovery := *progress
	checks, writes, planned, err := s.stageStandbyRecords(ctx, live, member, recovery, base, rows, proofs)
	if err != nil {
		return 0, err
	}
	if len(rows) != 0 {
		recovery.After = rows[len(rows)-1].cursor
	}
	if !more {
		recovery.finishScanScope()
	}
	write, err := s.standbyRecoveryWrite(recovery)
	if err != nil {
		return 0, err
	}
	singleRecord := len(rows) == 1 && len(writes) != 0
	writes = append(writes, write)
	applied, revision, err := s.commitStandbyPage(ctx, checks, writes, singleRecord, proofs, maxMotionOperationsPerList, timing)
	if err != nil {
		return 0, err
	}
	if !applied {
		return 0, ErrConflict
	}
	s.recordHandoffOutcome(Aborted, planned.aborted)
	if timing != nil {
		timing.acknowledgedPages++
		timing.preparedRows += planned.prepared
	}
	*progress = recovery
	return revision, nil
}

type standbyPageChanges struct {
	prepared int
	aborted  uint64
}

func (s *Store) stageStandbyRecords(ctx context.Context, live topologySnapshot, member mesh.Member,
	recovery standbyRecovery, base []authoritykv.Check, rows []recordPageRow, proofs map[string]motionRecordValue,
) ([]authoritykv.Check, []authoritykv.Write, standbyPageChanges, error) {
	checks := append([]authoritykv.Check(nil), base...)
	var writes []authoritykv.Write
	members := make(map[foundation.NodeID]standbyPeer)
	var changes standbyPageChanges
	for _, row := range rows {
		value := row.value
		proof, proved := proofs[value.Key]
		r := proof.effective
		if !proved {
			var err error
			r, err = decodeRecord(value)
			if err != nil {
				return nil, nil, standbyPageChanges{}, err
			}
		}
		if value.Key != s.recordKey(r.Authority.Entity) {
			return nil, nil, standbyPageChanges{}, ErrConflict
		}
		if r.Deleted || r.Authority.Cell != recovery.Cell {
			continue
		}
		check, pending, err := s.stageStandbyRecord(ctx, live, member, recovery, &r, members)
		if err != nil {
			return nil, nil, standbyPageChanges{}, err
		}
		if !pending {
			continue
		}
		checks = append(checks, s.recordCheck(r))
		if check.Key != "" && !slices.Contains(checks, check) {
			checks = append(checks, check)
		}
		before := workTargets(r)
		r.Authority = assign(r.Authority.Entity, r.Authority.Epoch+1, member)
		r.Fencing, err = newFence()
		if err != nil {
			return nil, nil, standbyPageChanges{}, err
		}
		if inProgress(r.Migration) {
			if s.hasStickyGeometryStandby() {
				if err := s.releaseStickyOffload(ctx, s.kv.Get, r.Authority.Entity, r.Migration.ID, &checks, &writes); err != nil {
					return nil, nil, standbyPageChanges{}, err
				}
			}
			// A smaller retry can reuse the original physical sample.
			aborted := *r.Migration
			aborted.Stage = Aborted
			r.Migration = &aborted
			changes.aborted++
			writes, err = s.addMigrationOutcome(writes, r)
			if err != nil {
				return nil, nil, standbyPageChanges{}, err
			}
		}
		raw, err := json.Marshal(r)
		if err != nil {
			return nil, nil, standbyPageChanges{}, err
		}
		writes, err = s.appendCanonicalWork(ctx, &checks, writes, before, r)
		if err != nil {
			return nil, nil, standbyPageChanges{}, err
		}
		writes = append(writes, authoritykv.Write{Key: value.Key, Data: raw})
		changes.prepared++
	}
	return checks, writes, changes, nil
}

func (s *Store) commitStandbyPage(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write,
	singleRecord bool, proofs map[string]motionRecordValue, operationLimit int, timing *standbyTiming,
) (bool, int64, error) {
	if len(proofs) == 0 {
		if timing != nil {
			started := time.Now()
			timing.commitAttempts++
			defer func() { timing.commit += time.Since(started) }()
		}
		applied, err := s.commitTopologyPage(ctx, checks, writes, singleRecord)
		return applied, 0, err
	}
	// A page sample only plans the write. The translated CAS still requires
	// the exact physical base and motion-page revisions that produced it.
	checks, writes, valid, err := s.motionPages.translatePhysicalTransaction(checks, writes, proofs)
	if !valid || err != nil {
		return false, 0, err
	}
	stamps, err := s.workRosterStampWrites(writes)
	if err != nil {
		return false, 0, err
	}
	// Leave room for placement admission, the affected cohorts and roster
	// writes. Etcd bounds the compare and success lists individually.
	if len(checks)+1 > operationLimit || len(writes)+len(stamps) > operationLimit {
		return false, 0, ErrTopologyLimit
	}
	if !singleRecord {
		physicalChecks := append(checks, s.placementWriteFence)
		if err := topologyByteBudget(physicalChecks, writes, stamps...); err != nil {
			return false, 0, err
		}
	}
	// Use native acknowledgements on the compact etcd path. A custom storage
	// adapter keeps its existing Transact and durable re-read contract.
	_, wantRevision := s.motionPages.raw.(*authoritykv.Etcd)
	if timing != nil {
		started := time.Now()
		timing.commitAttempts++
		defer func() { timing.commit += time.Since(started) }()
	}
	return s.transactAuthorityUsing(ctx, s.motionPages.raw, checks, nil, writes, wantRevision)
}

func (r *standbyRecovery) finishScanScope() {
	switch r.Scan {
	case standbyScanTarget:
		// Scan the new target before moving rows to it from other scopes.
		r.Scan, r.After = standbyScanSource, ""
		if len(r.PreviousTargets) != 0 {
			r.Scan = standbyScanPrevious
		}
	case standbyScanPrevious:
		r.After = ""
		r.PreviousIndex++
		if r.PreviousIndex == len(r.PreviousTargets) {
			r.Scan, r.PreviousIndex = standbyScanSource, 0
		}
	default:
		r.Scanned = true
	}
}

type standbyPeer struct {
	member mesh.Member
	value  authoritykv.Value
}

func (s *Store) stageStandbyRecord(ctx context.Context, live topologySnapshot, member mesh.Member, recovery standbyRecovery,
	r *Record, members map[foundation.NodeID]standbyPeer,
) (authoritykv.Check, bool, error) {
	owner := r.Authority.Node
	if !live.allows(recovery.Failed, recovery.Cell, r.State.Position) ||
		(owner != recovery.Failed && owner != recovery.Target.Node && !slices.Contains(recovery.PreviousTargets, owner)) {
		return authoritykv.Check{}, false, ErrConflict
	}
	if r.Authority == assign(r.Authority.Entity, r.Authority.Epoch, member) {
		return authoritykv.Check{}, false, nil
	}
	if r.Authority.Epoch == math.MaxUint64 {
		return authoritykv.Check{}, false, ErrConflict
	}
	m := r.Migration
	if !inProgress(m) || phase(m.Stage) < phase(TargetReady) ||
		m.Source.Incarnation != recovery.SourceIncarnation || m.Source != identity(r.Authority) ||
		m.SourceEpoch != r.Authority.Epoch || m.SourceFencing != r.Fencing || !live.allowsMigration(*r, *m) {
		return authoritykv.Check{}, true, nil
	}
	// A live Ready target may still earn its committed destination and
	// receipt through normal source-loss recovery. Only an absent or
	// replaced target can be abandoned at this stage.
	peer, cached := members[m.Target.Node]
	if !cached {
		var err error
		peer.member, peer.value, err = s.memberValue(ctx, m.Target.Node)
		if err != nil {
			return authoritykv.Check{}, false, err
		}
		members[m.Target.Node] = peer
	}
	if memberIdentity(peer.member) == m.Target && peer.member.Cell == m.TargetCell {
		return authoritykv.Check{}, false, ErrFrozen
	}
	return authoritykv.Check{Key: s.memberKey(m.Target.Node), Revision: peer.value.Revision}, true, nil
}

func (s *Store) writeStandbyProgress(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write, recovery standbyRecovery) error {
	progress, err := s.standbyRecoveryWrite(recovery)
	if err != nil {
		return err
	}
	return s.commitStandby(ctx, checks, append(writes, progress))
}

func (s *Store) publishStandbyRecovery(ctx context.Context, live topologySnapshot, recovery standbyRecovery, checks []authoritykv.Check, timing *standbyTiming) (mesh.Topology, error) {
	started := time.Now()
	defer func() { timing.publish += time.Since(started) }()
	proposed := standbyLayout(live, recovery.Plan)
	proposed.ChangedAt = time.Now().UTC()
	topology, err := s.topologyWrite(proposed)
	if err != nil {
		return mesh.Topology{}, err
	}
	receipt, err := json.Marshal(topologyReceipt{
		ExpectedVersion: recovery.Plan.ExpectedVersion, Result: proposed, FailedNode: recovery.Failed, EarlyFence: recovery.EarlyFence,
	})
	if err != nil {
		return mesh.Topology{}, err
	}
	receiptKey := s.topologyReceiptKey(recovery.Plan.ID)
	checks = append(checks, authoritykv.Check{Key: receiptKey})
	writes := []authoritykv.Write{
		topology, {Key: receiptKey, Data: receipt},
		{Key: s.standbyRecoveryKey(), Delete: true}, {Key: s.standbyFenceKey(recovery.Failed), Delete: true},
	}
	err = s.commitStandby(ctx, checks, writes)
	if err == nil {
		return proposed, nil
	}
	if errors.Is(err, ErrConflict) || errors.Is(err, authoritykv.ErrResultUnknown) {
		prior, found, readErr := s.replayTopology(ctx, recovery.Plan, recovery.Failed)
		if found {
			return prior, readErr
		}
		if readErr != nil {
			return mesh.Topology{}, errors.Join(err, readErr)
		}
	}
	return mesh.Topology{}, err
}

func (s *Store) commitStandby(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) error {
	ok, err := s.commitTopology(ctx, checks, writes)
	if err == nil && !ok {
		return ErrConflict
	}
	return err
}
