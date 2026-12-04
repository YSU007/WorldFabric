package authority

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/telemetry"
	"distributed_world_engine/protocol/mesh"
)

var (
	ErrTopologyCanceled  = errors.New("topology change was canceled")
	errGeometryRetry     = errors.New("topology transition comparison lost")
	errGeometryPreflight = errors.New("topology preflight rejected an entity")
	errGeometryDrainLost = errors.New("topology cannot drain an unrecoverable handoff")
)

const (
	geometryDrain     = "draining"
	geometryPreflight = "preflight"
	geometryStage     = "staging"
)

type geometryTransition struct {
	Request   mesh.TopologyPlan  `json:"request"`
	StartedAt time.Time          `json:"started_at"`
	Phase     string             `json:"phase"`
	Scoped    bool               `json:"scoped,omitempty"`
	Cursor    string             `json:"cursor,omitempty"`
	Scope     int                `json:"scope,omitempty"`
	Complete  bool               `json:"complete,omitempty"`
	Written   bool               `json:"written,omitempty"`
	Processed uint64             `json:"processed,omitempty"`
	Targets   []mesh.Member      `json:"targets,omitempty"`
	Retargets []geometryRetarget `json:"retargets,omitempty"`
}

type geometryLayout struct {
	next      mesh.Topology
	partition *partition.Fixed
	frozen    []foundation.CellID
	targets   []mesh.Assignment
	nodes     []foundation.NodeID
	previous  map[foundation.CellID][]foundation.NodeID
}

func (s *Store) geometryKey() string { return s.prefix + "geometry-transition" }

func (s *Store) readGeometry(ctx context.Context) (geometryTransition, int64, error) {
	var change geometryTransition
	row, found, err := s.kv.Get(ctx, s.geometryKey())
	if err != nil || !found {
		return change, 0, err
	}
	if err := json.Unmarshal(row.Data, &change); err != nil {
		return change, 0, fmt.Errorf("decode topology transition: %w", err)
	}
	if !validTopologyPlan(change.Request) || change.Scope < 0 || change.StartedAt.IsZero() ||
		(change.Phase != geometryDrain && change.Phase != geometryPreflight && change.Phase != geometryStage) {
		return geometryTransition{}, 0, ErrConflict
	}
	return change, row.Revision, nil
}

func validTopologyPlan(plan mesh.TopologyPlan) bool {
	return validName(plan.ID) && plan.ExpectedVersion != 0 && plan.ExpectedVersion != math.MaxUint64 &&
		topologyNamesValid(plan.Assignments)
}

// ApplyTopology makes small changes atomically and moves larger changes in
// bounded durable batches. Staged requests use the bounded path directly.
func (s *Store) ApplyTopology(ctx context.Context, plan mesh.TopologyPlan) (mesh.Topology, error) {
	return s.applyTopologyPlan(ctx, plan, nil)
}

func (s *Store) applyTopologyPlan(ctx context.Context, plan mesh.TopologyPlan, balanceAdmission []authoritykv.Check) (mesh.Topology, error) {
	if !validTopologyPlan(plan) {
		return mesh.Topology{}, ErrConflict
	}
	ordered := mesh.Topology{Assignments: plan.Assignments}
	canonicalTopology(&ordered)
	plan.Assignments = ordered.Assignments

	for {
		if err := ctx.Err(); err != nil {
			return mesh.Topology{}, err
		}
		change, revision, err := s.readGeometry(ctx)
		if err != nil {
			return mesh.Topology{}, err
		}
		if revision != 0 {
			if prior, found, err := s.replayTopology(ctx, plan, ""); err != nil || found {
				return prior, err
			}
			if change.Request.ID != plan.ID {
				return mesh.Topology{}, ErrFrozen
			}
			if change.Request.ExpectedVersion != plan.ExpectedVersion || !slices.Equal(change.Request.Assignments, plan.Assignments) {
				return mesh.Topology{}, ErrConflict
			}
			top, _, err := s.runGeometry(ctx, &plan)
			return top, err
		}
		if !plan.Staged {
			top, err := s.applyTopology(ctx, plan, balanceAdmission...)
			if !errors.Is(err, ErrTopologyLimit) {
				return top, err
			}
		}
		if prior, found, err := s.replayTopology(ctx, plan, ""); err != nil || found {
			return prior, err
		}
		if err := s.checkBalanceAdmission(ctx, balanceAdmission); err != nil {
			return mesh.Topology{}, err
		}
		if err := s.reserveGeometry(ctx, plan, balanceAdmission); err != nil {
			if errors.Is(err, errGeometryRetry) {
				continue
			}
			if errors.Is(err, authoritykv.ErrResultUnknown) || errors.Is(err, ErrFrozen) {
				// An identical reservation may already be durable.
				current, rev, readErr := s.readGeometry(ctx)
				if readErr == nil && rev != 0 && current.Request.ID == plan.ID {
					continue
				}
			}
			return mesh.Topology{}, err
		}
		top, _, err := s.runGeometry(ctx, &plan)
		return top, err
	}
}

func (s *Store) TopologyProgress(ctx context.Context) (mesh.TopologyProgress, error) {
	if s.stickyBalanceEnabled {
		return s.stickyBalanceProgress(ctx)
	}
	change, rev, err := s.readGeometry(ctx)
	if err != nil {
		return mesh.TopologyProgress{}, err
	}
	if rev == 0 {
		return mesh.TopologyProgress{}, ErrNotFound
	}
	return mesh.TopologyProgress{ID: change.Request.ID, ExpectedVersion: change.Request.ExpectedVersion,
		Phase: change.Phase, Processed: change.Processed, StartedAt: change.StartedAt}, nil
}

func (s *Store) ResumeTopology(ctx context.Context) (mesh.Topology, bool, error) {
	return s.runGeometry(ctx, nil)
}

func (s *Store) runGeometry(ctx context.Context, request *mesh.TopologyPlan) (mesh.Topology, bool, error) {
	for {
		if err := ctx.Err(); err != nil {
			return mesh.Topology{}, false, err
		}
		change, revision, err := s.readGeometry(ctx)
		if err != nil {
			return mesh.Topology{}, false, err
		}
		if revision == 0 || (request != nil && change.Request.ID != request.ID) {
			if request == nil {
				return mesh.Topology{}, false, nil
			}
			top, found, err := s.replayTopology(ctx, *request, "")
			if !found && err == nil {
				err = ErrConflict
			}
			return top, found, err
		}
		if request == nil {
			request = &change.Request
		}
		if request.ExpectedVersion != change.Request.ExpectedVersion || !slices.Equal(request.Assignments, change.Request.Assignments) {
			return mesh.Topology{}, false, ErrConflict
		}
		top, applied, err := s.geometryStep(ctx, change, revision)
		if errors.Is(err, errGeometryRetry) {
			continue
		}
		if !change.Written && (errors.Is(err, ErrTopologyLimit) || errors.Is(err, errGeometryPreflight) ||
			errors.Is(err, errGeometryDrainLost)) {
			// A deterministic rejection before the first entity write
			// releases admission and retains a cancellation receipt.
			cancelErr := s.cancelGeometry(ctx, change, revision)
			if errors.Is(cancelErr, errGeometryRetry) {
				continue // The failure predates the current plan revision.
			}
			if cancelErr != nil {
				return mesh.Topology{}, false, errors.Join(err, cancelErr)
			}
			if errors.Is(err, errGeometryDrainLost) {
				err = errors.Join(ErrTopologyCanceled, err)
			}
		}
		if applied || err != nil {
			return top, applied, err
		}
	}
}

func (s *Store) reserveGeometry(ctx context.Context, plan mesh.TopologyPlan, balanceAdmission []authoritykv.Check) error {
	live, err := s.topologyAt(ctx)
	if err != nil {
		return err
	}
	if live.StickyOwnership {
		return ErrStickyFixedLayout
	}
	if live.revision == 0 {
		return ErrNotFound
	}
	if live.Version != plan.ExpectedVersion {
		return ErrConflict
	}
	if live.admission != nil {
		return ErrFrozen
	}
	layout, err := makeGeometryLayout(live.Topology, plan)
	if err != nil {
		return err
	}
	reservation, err := s.checkAt(ctx, s.standbyRecoveryKey())
	if err != nil {
		return err
	}
	if reservation.Revision != 0 {
		return ErrFrozen
	}
	schema, mode, err := s.workSchema(ctx)
	if err != nil {
		return err
	}
	if rebuildingWorkSchema(mode) {
		return ErrWorkIndexUpgrade
	}
	members, memberChecks, err := s.geometryMembers(ctx, layout.targets)
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	change := geometryTransition{Request: plan, Phase: geometryDrain, StartedAt: now, Scoped: mode != 0}
	base := []authoritykv.Check{s.topologyCheck(live), {Key: s.geometryKey()}, reservation,
		{Key: s.topologyReceiptKey(plan.ID)}, schema}
	checks := append(base, memberChecks...)
	checks, err = addTopologyAdmissionChecks(checks, balanceAdmission)
	if err != nil {
		return err
	}
	admission, err := s.geometryAdmission(live.Topology, &topologyAdmission{ChangeID: plan.ID})
	if err != nil {
		return err
	}
	// Check the largest phase metadata and final publication before
	// reserving admission. Future writes still check their exact budgets.
	estimated := change
	estimated.Targets = members
	estimated.Phase = geometryPreflight
	estimated.Cursor = s.longestGeometryCursor(change, layout)
	estimated.Scope = len(layout.nodes)
	prepareWrite, err := s.geometryWrite(estimated)
	if err != nil {
		return err
	}
	frozenWrite, err := s.geometryAdmission(live.Topology, &topologyAdmission{ChangeID: plan.ID, FrozenCells: layout.frozen})
	if err != nil {
		return err
	}
	if err := topologyBudget(checks, []authoritykv.Write{frozenWrite, prepareWrite}); err != nil {
		return err
	}
	layout.next.ChangedAt = now
	final, err := s.geometryPublication(change, layout.next)
	if err != nil {
		return err
	}
	if err := topologyBudget(checks, final); err != nil {
		return err
	}
	return s.writeGeometryProgress(ctx, checks, []authoritykv.Write{admission}, change)
}

func makeGeometryLayout(live mesh.Topology, plan mesh.TopologyPlan) (geometryLayout, error) {
	proposed := mesh.Topology{Version: plan.ExpectedVersion + 1, GeometryVersion: plan.ExpectedVersion + 1,
		Bounds: live.Bounds, Assignments: plan.Assignments, ChangeID: plan.ID, MotionBarriers: live.MotionBarriers}
	layout, err := proposed.Layout()
	if err != nil {
		return geometryLayout{}, fmt.Errorf("%w: %w", ErrConflict, err)
	}
	result := geometryLayout{next: proposed, partition: layout}
	oldCells, newCells := make(map[foundation.CellID]mesh.Assignment), make(map[foundation.CellID]mesh.Assignment)
	for _, assignment := range live.Assignments {
		oldCells[assignment.Cell] = assignment
	}
	for _, assignment := range proposed.Assignments {
		newCells[assignment.Cell] = assignment
		if assignment != oldCells[assignment.Cell] {
			result.targets = append(result.targets, assignment)
			result.nodes = append(result.nodes, assignment.Node)
			result.frozen = append(result.frozen, assignment.Cell)
		}
	}
	for _, assignment := range live.Assignments {
		if assignment != newCells[assignment.Cell] {
			result.nodes = append(result.nodes, assignment.Node)
			result.frozen = append(result.frozen, assignment.Cell)
		}
	}
	slices.Sort(result.frozen)
	slices.Sort(result.nodes)
	result.frozen = slices.Compact(result.frozen)
	result.nodes = slices.Compact(result.nodes)
	return result, nil
}

func (s *Store) geometryMembers(ctx context.Context, assignments []mesh.Assignment) ([]mesh.Member, []authoritykv.Check, error) {
	if len(assignments) > authoritykv.MaxReadBatch {
		return nil, nil, ErrTopologyLimit
	}
	keys := make([]string, 0, 2*len(assignments))
	for _, a := range assignments {
		keys = append(keys, s.memberKey(a.Node), s.nodeAdmissionKey(a.Node))
	}
	reads := exactRead{kv: s.kv}
	for batch := range slices.Chunk(keys, authoritykv.MaxReadBatch) {
		if err := reads.load(ctx, batch...); err != nil {
			return nil, nil, err
		}
	}
	members := make([]mesh.Member, len(assignments))
	checks := make([]authoritykv.Check, len(assignments))
	for i, a := range assignments {
		member, value, err := s.readMemberValue(ctx, reads.get, a.Node)
		if err != nil {
			return nil, nil, err
		}
		if value.Revision == 0 || member.Cell != a.Cell {
			return nil, nil, fmt.Errorf("%w: node %q is not attached to cell %q", ErrNoMember, a.Node, a.Cell)
		}
		admission, revision, err := s.readNodeAdmission(ctx, reads.get, a.Node)
		if err != nil {
			return nil, nil, err
		}
		if revision != 0 && (admission.Retired || admission.Cell != a.Cell || admission.Zone != a.Zone) {
			return nil, nil, ErrConflict
		}
		// The placement of an attached dynamic NodeID is immutable.
		// Retirement requires membership absence and fences reattachment.
		members[i] = member
		checks[i] = authoritykv.Check{Key: s.memberKey(a.Node), Revision: value.Revision}
	}
	return members, checks, nil
}

func (s *Store) geometryAdmission(live mesh.Topology, admission *topologyAdmission) (authoritykv.Write, error) {
	return s.topologyRecordWrite(live, admission)
}

func (s *Store) geometryWrite(change geometryTransition) (authoritykv.Write, error) {
	data, err := json.Marshal(change)
	return authoritykv.Write{Key: s.geometryKey(), Data: data}, err
}

func (s *Store) geometryReceipt(change geometryTransition, result mesh.Topology, canceled bool) (authoritykv.Write, error) {
	receipt := topologyReceipt{
		ExpectedVersion: change.Request.ExpectedVersion, Result: result, Canceled: canceled, Retargets: change.Retargets,
	}
	if len(change.Retargets) != 0 {
		var err error
		receipt.RequestDigest, err = topologyAssignmentsDigest(change.Request.Assignments)
		if err != nil {
			return authoritykv.Write{}, err
		}
	}
	raw, err := json.Marshal(receipt)
	return authoritykv.Write{Key: s.topologyReceiptKey(change.Request.ID), Data: raw}, err
}

func (s *Store) geometryPublication(change geometryTransition, result mesh.Topology) ([]authoritykv.Write, error) {
	topology, err := s.topologyWrite(result)
	if err != nil {
		return nil, err
	}
	receipt, err := s.geometryReceipt(change, result, false)
	if err != nil {
		return nil, err
	}
	return []authoritykv.Write{topology, receipt, {Key: s.geometryKey(), Delete: true}}, nil
}

func (s *Store) writeGeometryProgress(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write, change geometryTransition) error {
	progress, err := s.geometryWrite(change)
	if err != nil {
		return err
	}
	return s.commitGeometry(ctx, checks, append(writes, progress))
}

func (s *Store) commitGeometry(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) error {
	ok, err := s.commitTopology(ctx, checks, writes)
	if err == nil && !ok {
		return errGeometryRetry
	}
	return err
}

// A replay can recover the command result after an unknown response, but
// only the worker with an acknowledged publication can emit its native event.
func (s *Store) commitGeometryPublication(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write,
	topology mesh.Topology, geometry runtimeevents.GeometryPublication,
) (bool, error) {
	journal := s.LifecycleEvents()
	if journal == nil {
		return s.commitTopology(ctx, checks, writes)
	}
	if err := s.checkTopologyPageBudget(checks, writes, false); err != nil {
		return false, err
	}
	applied, revision, err := s.transactRevision(ctx, checks, nil, writes)
	if err != nil || !applied {
		s.noteLifecycleResult(err)
		return applied, err
	}
	if revision <= 0 {
		journal.NoteLoss()
		return true, nil
	}
	trace, span := telemetry.TraceIdentifiers(ctx)
	journal.Publish(runtimeevents.Event{Type: runtimeevents.GeometryPublished, At: time.Now().UTC(),
		CorrelationID: strings.Clone(topology.ChangeID), TopologyVersion: topology.Version, Revision: revision,
		Geometry: &geometry, TraceID: trace, SpanID: span})
	return true, nil
}

// CancelTopology releases a reservation only while canonical authority records
// are untouched. A cancellation receipt makes the ChangeID immutable.
func (s *Store) CancelTopology(ctx context.Context, id string) error {
	if !validName(id) {
		return ErrConflict
	}
	if s.stickyBalanceEnabled {
		return s.cancelStickyBalance(ctx, id)
	}
	for {
		change, revision, err := s.readGeometry(ctx)
		if err != nil {
			return err
		}
		if revision == 0 || change.Request.ID != id {
			receipt, found, err := s.readTopologyReceipt(ctx, id)
			if err != nil {
				return err
			}
			if !found {
				return ErrNotFound
			}
			if !receipt.Canceled {
				return ErrConflict
			}
			return nil
		}
		if err := s.cancelGeometry(ctx, change, revision); !errors.Is(err, errGeometryRetry) {
			return err
		}
	}
}

func (s *Store) cancelGeometry(ctx context.Context, change geometryTransition, revision int64) error {
	if change.Written {
		return ErrConflict
	}
	id := change.Request.ID
	live, err := s.topologyAt(ctx)
	if err != nil {
		return err
	}
	if live.admission == nil || live.admission.ChangeID != id {
		return errGeometryRetry
	}
	open, err := s.topologyWrite(live.Topology)
	if err != nil {
		return err
	}
	canceled := mesh.Topology{ChangeID: id, Assignments: change.Request.Assignments}
	receipt, err := s.geometryReceipt(change, canceled, true)
	if err != nil {
		return err
	}
	checks := []authoritykv.Check{s.topologyCheck(live), {Key: s.geometryKey(), Revision: revision}, {Key: receipt.Key}}
	writes := []authoritykv.Write{open, receipt, {Key: s.geometryKey(), Delete: true}}
	err = s.commitGeometry(ctx, checks, writes)
	if errors.Is(err, authoritykv.ErrResultUnknown) {
		prior, found, readErr := s.readTopologyReceipt(ctx, id)
		if readErr == nil && found && prior.Canceled {
			return nil
		}
	}
	return err
}
