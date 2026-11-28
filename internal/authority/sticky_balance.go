package authority

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// StickyBalanceProgress is the durable cursor of one admitted automatic
// resize. A split publishes before scanning; a merge drains before publishing.
// The cursor records the last visited work key, in storage key order.
type StickyBalanceProgress struct {
	Plan            mesh.TopologyPlan   `json:"plan"`
	Source          mesh.Assignment     `json:"source"`
	Target          mesh.Assignment     `json:"target"`
	Split           bool                `json:"split"`
	TopologyVersion uint64              `json:"topology_version"`
	Cursor          foundation.EntityID `json:"cursor"`
	Processed       uint64              `json:"processed"`
	StartedAt       time.Time           `json:"started_at"`
	Revision        int64               `json:"-"`
}

func (s *Store) stickyBalanceKey() string { return s.prefix + "sticky-balance" }

func (s *Store) readStickyBalance(ctx context.Context, get readKey) (StickyBalanceProgress, bool, error) {
	var job StickyBalanceProgress
	row, found, err := get(ctx, s.stickyBalanceKey())
	if err != nil || !found {
		return job, found, err
	}
	if row.Revision <= 0 || row.LeaseID != 0 || len(row.Data) > maxTopologyBytes ||
		json.Unmarshal(row.Data, &job) != nil || !validStickyBalanceJob(job) {
		return StickyBalanceProgress{}, true, ErrConflict
	}
	job.Revision = row.Revision
	return job, true, nil
}

func validStickyBalancePlan(plan mesh.TopologyPlan) bool {
	return validName(plan.ID) && plan.ExpectedVersion > 0 && plan.ExpectedVersion < math.MaxUint64 && !plan.Staged &&
		len(plan.Assignments) > 0 && len(plan.Assignments) <= mesh.MaxStickyAssignments && topologyNamesValid(plan.Assignments)
}

func validStickyBalanceJob(job StickyBalanceProgress) bool {
	if job.StartedAt.IsZero() || !validStickyBalancePlan(job.Plan) || !topologyNamesValid([]mesh.Assignment{job.Source, job.Target}) ||
		job.Source.Cell == job.Target.Cell || job.Source.Node == job.Target.Node ||
		!job.Source.Bounds.Valid() || !job.Target.Bounds.Valid() {
		return false
	}
	source, sourceFound := stickyBalanceAssignment(job.Plan.Assignments, job.Source.Cell)
	target, targetFound := stickyBalanceAssignment(job.Plan.Assignments, job.Target.Cell)
	if job.Split {
		return job.TopologyVersion == job.Plan.ExpectedVersion+1 && sourceFound && targetFound &&
			source == job.Source && target == job.Target
	}
	return job.TopologyVersion == job.Plan.ExpectedVersion && !sourceFound && targetFound &&
		target.Node == job.Target.Node && target.Zone == job.Target.Zone &&
		stickyRectangularUnion(target.Bounds, job.Source.Bounds, job.Target.Bounds)
}

func stickyBalanceAssignment(assignments []mesh.Assignment, cell foundation.CellID) (mesh.Assignment, bool) {
	for _, assignment := range assignments {
		if assignment.Cell == cell {
			return assignment, true
		}
	}
	return mesh.Assignment{}, false
}

func sameStickyBalancePlan(a, b mesh.TopologyPlan) bool {
	return a.ID == b.ID && a.ExpectedVersion == b.ExpectedVersion && a.Staged == b.Staged && slices.Equal(a.Assignments, b.Assignments)
}

// StickyBalance returns the persisted job, if any, independently of its
// scheduler's lifetime.
func (s *Store) StickyBalance(ctx context.Context) (StickyBalanceProgress, bool, error) {
	return s.readStickyBalance(ctx, s.kv.Get)
}

type stickyBalanceObservation struct {
	topology topologySnapshot
	job      StickyBalanceProgress
	present  bool
	frozen   bool
	guards   []authoritykv.Check
}

func (s *Store) observeStickyBalance(ctx context.Context) (stickyBalanceObservation, error) {
	if !s.stickyBalanceEnabled {
		return stickyBalanceObservation{}, ErrStickyFixedLayout
	}
	jobKey, topology := s.stickyBalanceKey(), s.topologyKey()
	slot, staged, standby := s.stickyOffloadKey(), s.geometryKey(), s.standbyRecoveryKey()
	keys := []string{jobKey, topology, slot, staged, standby}
	reads := exactRead{kv: s.kv}
	if err := reads.load(ctx, keys...); err != nil {
		return stickyBalanceObservation{}, err
	}
	if len(reads.values) != len(keys) {
		return stickyBalanceObservation{}, ErrPlacementSnapshot
	}
	top, err := s.readTopology(ctx, reads.get)
	if err != nil {
		return stickyBalanceObservation{}, err
	}
	if !top.stickyBalance || top.revision <= 0 {
		return stickyBalanceObservation{}, ErrPlacementMode
	}
	job, found, err := s.readStickyBalance(ctx, reads.get)
	if err != nil {
		return stickyBalanceObservation{}, err
	}
	frozen := reads.values[slot].Revision != 0 || reads.values[staged].Revision != 0 || reads.values[standby].Revision != 0
	guards := []authoritykv.Check{s.topologyCheck(top), {Key: jobKey, Revision: job.Revision}, {Key: slot}, {Key: staged}, {Key: standby}}
	return stickyBalanceObservation{topology: top, job: job, present: found, frozen: frozen, guards: guards}, nil
}

func (s *Store) stickyBalanceWorkCheck(ctx context.Context) (authoritykv.Check, error) {
	schema, mode, err := s.workSchema(ctx)
	if err != nil {
		return authoritykv.Check{}, err
	}
	if rebuildingWorkSchema(mode) {
		return authoritykv.Check{}, ErrWorkIndexUpgrade
	}
	if !deployedWorkSchema(mode) {
		return authoritykv.Check{}, ErrWorkIndexRequired
	}
	return schema, nil
}

// StartStickyBalance admits a measured split or merge. The split and its
// receipt share a transaction with the job; a merge starts by reserving its
// drain before moving any authority.
func (s *Store) StartStickyBalance(ctx context.Context, token *BalanceAuthority, plan mesh.TopologyPlan,
	sourceCell, targetCell foundation.CellID, observedRev int64, participants []mesh.Member,
) (mesh.Topology, error) {
	if !validStickyBalancePlan(plan) || !validName(string(sourceCell)) || !validName(string(targetCell)) ||
		sourceCell == targetCell || len(participants) != 2 {
		return mesh.Topology{}, ErrConflict
	}
	if _, err := s.balanceRoleChecks(token); err != nil || observedRev <= 0 {
		return mesh.Topology{}, ErrFenced
	}
	plan.Assignments = slices.Clone(plan.Assignments)
	proposed := mesh.Topology{Assignments: plan.Assignments}
	canonicalTopology(&proposed)
	plan.Assignments = proposed.Assignments
	state, err := s.observeStickyBalance(ctx)
	if err != nil {
		return mesh.Topology{}, err
	}
	if result, found, err := s.replayTopology(ctx, plan, ""); err != nil || found {
		return result, err
	}
	if state.present {
		if sameStickyBalancePlan(state.job.Plan, plan) && state.job.Source.Cell == sourceCell && state.job.Target.Cell == targetCell {
			return state.topology.Topology, nil
		}
		return mesh.Topology{}, ErrFrozen
	}
	if state.frozen {
		return mesh.Topology{}, ErrFrozen
	}
	live := state.topology
	if live.revision != observedRev || live.Version != plan.ExpectedVersion {
		return mesh.Topology{}, ErrFenced
	}
	job, err := planStickyBalance(live.Topology, plan, sourceCell, targetCell)
	if err != nil {
		return mesh.Topology{}, err
	}
	for _, assignment := range []mesh.Assignment{job.Source, job.Target} {
		if !slices.ContainsFunc(participants, func(member mesh.Member) bool {
			return member.Node == assignment.Node && member.Cell == assignment.Cell
		}) {
			return mesh.Topology{}, ErrFenced
		}
	}
	admission, err := s.measuredTopologyChecks(ctx, token, observedRev, participants)
	if err != nil {
		return mesh.Topology{}, err
	}
	schema, err := s.stickyBalanceWorkCheck(ctx)
	if err != nil {
		return mesh.Topology{}, err
	}
	admission = append(admission, schema)
	write, err := s.stickyBalanceWrite(job)
	if err != nil {
		return mesh.Topology{}, err
	}
	if job.Split {
		return s.applyStickyGeometry(ctx, plan, 0, admission, []authoritykv.Write{write})
	}
	checks, err := addTopologyAdmissionChecks(state.guards, admission)
	if err != nil {
		return mesh.Topology{}, err
	}
	checks = append(checks, authoritykv.Check{Key: s.topologyReceiptKey(plan.ID)})
	ok, err := s.commitTopology(ctx, checks, []authoritykv.Write{write})
	if ok && err == nil {
		return live.Topology, nil
	}
	if err != nil && !errors.Is(err, authoritykv.ErrResultUnknown) {
		return mesh.Topology{}, err
	}
	// Both concurrent admission and a lost response can leave the exact
	// job present. The same operation may already have published its receipt.
	if result, found, replayErr := s.replayTopology(ctx, plan, ""); found || replayErr != nil {
		if found {
			return result, replayErr
		}
		return mesh.Topology{}, errors.Join(err, replayErr)
	}
	current, found, readErr := s.StickyBalance(ctx)
	if readErr != nil {
		return mesh.Topology{}, errors.Join(err, readErr)
	}
	if found && sameStickyBalancePlan(current.Plan, plan) && current.Source == job.Source && current.Target == job.Target {
		return live.Topology, nil
	}
	if err == nil {
		if fenceErr := s.checkBalanceAdmission(ctx, admission); fenceErr != nil {
			return mesh.Topology{}, fenceErr
		}
		err = ErrConflict
	}
	return mesh.Topology{}, err
}

func planStickyBalance(live mesh.Topology, plan mesh.TopologyPlan, sourceCell, targetCell foundation.CellID) (StickyBalanceProgress, error) {
	proposed := live
	proposed.Assignments = plan.Assignments
	if _, err := proposed.Layout(); err != nil {
		return StickyBalanceProgress{}, errors.Join(ErrConflict, err)
	}
	added, removed, err := validateStickyResizeShape(live, proposed)
	if err != nil {
		return StickyBalanceProgress{}, err
	}
	job := StickyBalanceProgress{Plan: plan, TopologyVersion: live.Version, StartedAt: time.Now().UTC()}
	source, sourceFound := stickyBalanceAssignment(live.Assignments, sourceCell)
	target, targetFound := stickyBalanceAssignment(live.Assignments, targetCell)
	switch {
	case added != nil && added.Cell == targetCell && sourceFound && !targetFound:
		kept, found := stickyBalanceAssignment(plan.Assignments, sourceCell)
		if !found || kept.Bounds == source.Bounds {
			return StickyBalanceProgress{}, ErrConflict
		}
		job.Source, job.Target, job.Split = kept, *added, true
		job.TopologyVersion++
	case removed != nil && removed.Cell == sourceCell && sourceFound && targetFound:
		job.Source, job.Target = *removed, target
	default:
		return StickyBalanceProgress{}, ErrConflict
	}
	if !validStickyBalanceJob(job) {
		return StickyBalanceProgress{}, ErrConflict
	}
	return job, nil
}

func (s *Store) stickyBalanceWrite(job StickyBalanceProgress) (authoritykv.Write, error) {
	data, err := json.Marshal(job)
	return authoritykv.Write{Key: s.stickyBalanceKey(), Data: data}, err
}

// StickyBalanceItem reads the next source work marker. It grants no right to
// mutate the row; Begin compares the current job, topology and authority.
func (s *Store) StickyBalanceItem(ctx context.Context, progress StickyBalanceProgress) (foundation.EntityID, bool, error) {
	if !s.stickyBalanceEnabled || progress.Revision <= 0 || !validStickyBalanceJob(progress) {
		return 0, false, ErrConflict
	}
	schema, err := s.stickyBalanceWorkCheck(ctx)
	if err != nil {
		return 0, false, err
	}
	prefix, after := s.workPrefix(progress.Source.Node), ""
	if progress.Cursor != 0 {
		after = prefix + idPart(progress.Cursor)
	}
	rows, more, err := authoritykv.ReadPage(ctx, s.kv, prefix, after, 1)
	if err != nil {
		return 0, false, err
	}
	if err := s.checkBalanceAdmission(ctx, []authoritykv.Check{schema}); err != nil {
		return 0, false, err
	}
	if len(rows) == 0 && !more {
		return 0, false, nil
	}
	if len(rows) != 1 || rows[0].Key <= after {
		return 0, false, ErrWorkIndexSchema
	}
	item, valid := decodeWorkMarker(prefix, rows[0], rows[0].Revision)
	if !valid {
		return 0, false, ErrWorkIndexSchema
	}
	return item.id, true, nil
}

// ContinueStickyBalance advances the exact observed job generation. A new
// scheduler can resume with its own role. A later routing publication
// invalidates the old job as soon as its reserved offload has finished.
func (s *Store) ContinueStickyBalance(ctx context.Context, token *BalanceAuthority, progress StickyBalanceProgress,
	next foundation.EntityID, done bool,
) (mesh.Topology, error) {
	if progress.Revision <= 0 || !validStickyBalanceJob(progress) {
		return mesh.Topology{}, ErrConflict
	}
	role, err := s.balanceRoleChecks(token)
	if err != nil {
		return mesh.Topology{}, err
	}
	state, err := s.observeStickyBalance(ctx)
	if err != nil {
		return mesh.Topology{}, err
	}
	job, live := state.job, state.topology
	if !state.present || job.Revision != progress.Revision || job.Cursor != progress.Cursor ||
		job.TopologyVersion != progress.TopologyVersion || job.Split != progress.Split ||
		job.Source != progress.Source || job.Target != progress.Target || !sameStickyBalancePlan(job.Plan, progress.Plan) {
		return mesh.Topology{}, ErrConflict
	}
	if state.frozen {
		return mesh.Topology{}, ErrFrozen
	}
	write := authoritykv.Write{Key: s.stickyBalanceKey(), Delete: true}
	if live.Version == job.TopologyVersion {
		if done && !job.Split {
			return s.applyStickyGeometry(ctx, job.Plan, job.Revision, role, []authoritykv.Write{write})
		}
		schema, err := s.stickyBalanceWorkCheck(ctx)
		if err != nil {
			return mesh.Topology{}, err
		}
		state.guards = append(state.guards, schema)
		if !done {
			if (next == 0 && job.Cursor != 0) || (job.Cursor != 0 && idPart(next) < idPart(job.Cursor)) {
				return mesh.Topology{}, ErrConflict
			}
			if next != job.Cursor {
				job.Cursor = next
				job.Processed++
			}
			write, err = s.stickyBalanceWrite(job)
			if err != nil {
				return mesh.Topology{}, err
			}
		}
	}
	checks, err := addTopologyAdmissionChecks(state.guards, role)
	if err != nil {
		return mesh.Topology{}, err
	}
	ok, err := s.commitTopology(ctx, checks, []authoritykv.Write{write})
	if err != nil {
		return mesh.Topology{}, err
	}
	if !ok {
		if err := s.checkBalanceAdmission(ctx, role); err != nil {
			return mesh.Topology{}, err
		}
		return mesh.Topology{}, ErrConflict
	}
	return live.Topology, nil
}
