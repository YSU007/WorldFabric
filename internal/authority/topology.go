package authority

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/movement"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// ErrTopologyLimit identifies a change that exceeds the bounded atomic transaction.
var ErrTopologyLimit = errors.New("topology change exceeds atomic transaction limits")

const (
	maxTopologyOperations = 96
	maxTopologyBytes      = 768 << 10
)

type topologySnapshot struct {
	mesh.Topology
	revision              int64
	admission             *topologyAdmission
	motion                movement.Constraint
	stickyGeometry        bool
	stickyGeometryStandby bool
	stickyResize          bool
	stickyBalance         bool
	stickyMotionPage      bool
}

type topologyAdmission struct {
	ChangeID    string              `json:"change_id"`
	FrozenCells []foundation.CellID `json:"frozen_cells,omitempty"`
}

type topologyRecord struct {
	mesh.Topology
	Admission *topologyAdmission `json:"admission,omitempty"`
}

type kinematicTopologyRecord struct {
	Topology topologyRecord `json:"kinematic_topology"`
}

type stickyTopologyRecord struct {
	Topology topologyRecord `json:"sticky_topology"`
}

type stickyGeometryTopologyRecord struct {
	Topology topologyRecord `json:"sticky_geometry_topology"`
}

type stickyGeometryStandbyTopologyRecord struct {
	Topology topologyRecord `json:"sticky_geometry_standby_topology"`
}
type stickyResizeTopologyRecord struct {
	Topology topologyRecord `json:"sticky_resize_topology"`
}
type stickyResizeStandbyTopologyRecord struct {
	Topology topologyRecord `json:"sticky_resize_standby_topology"`
}

type stickyBalanceTopologyRecord struct {
	Topology topologyRecord `json:"sticky_balance_topology"`
}
type stickyBalanceStandbyTopologyRecord struct {
	Topology topologyRecord `json:"sticky_balance_standby_topology"`
}
type stickyMotionPageTopologyRecord struct {
	Topology topologyRecord `json:"sticky_motion_page_topology"`
}

type stickyMotionPageStandbyTopologyRecord struct {
	Topology topologyRecord `json:"sticky_motion_page_standby_topology"`
}

type compiledTopologyMotion struct {
	world foundation.Bounds
	boxes []foundation.Bounds
	rule  *movement.Barriers
}

func (live topologySnapshot) frozen(cell foundation.CellID) bool {
	return live.admission != nil && slices.Contains(live.admission.FrozenCells, cell)
}

func (s *Store) topologyKey() string         { return s.prefix + "topology" }
func (s *Store) migrationBarrierKey() string { return s.prefix + "migration-barrier" }
func (s *Store) nextIDKey() string           { return s.prefix + "next-id" }
func (s *Store) topologyReceiptKey(id string) string {
	return s.prefix + "topology-changes/" + part(id)
}

func (s *Store) topologyAt(ctx context.Context) (topologySnapshot, error) {
	return s.readTopology(ctx, s.kv.Get)
}

func (s *Store) readTopology(ctx context.Context, get readKey) (topologySnapshot, error) {
	row, exists, err := get(ctx, s.topologyKey())
	if err != nil {
		return topologySnapshot{}, err
	}
	if !exists {
		if s.stickyMotionPage && s.placementWriteFence.Revision > 0 {
			return topologySnapshot{}, ErrPlacementMode
		}
		return topologySnapshot{}, nil
	}
	var stored struct {
		topologyRecord
		Kinematic               json.RawMessage `json:"kinematic_topology"`
		Sticky                  json.RawMessage `json:"sticky_topology"`
		StickyGeometry          json.RawMessage `json:"sticky_geometry_topology"`
		StickyGeometryStandby   json.RawMessage `json:"sticky_geometry_standby_topology"`
		StickyResize            json.RawMessage `json:"sticky_resize_topology"`
		StickyResizeStandby     json.RawMessage `json:"sticky_resize_standby_topology"`
		StickyBalance           json.RawMessage `json:"sticky_balance_topology"`
		StickyBalanceStandby    json.RawMessage `json:"sticky_balance_standby_topology"`
		StickyMotionPage        json.RawMessage `json:"sticky_motion_page_topology"`
		StickyMotionPageStandby json.RawMessage `json:"sticky_motion_page_standby_topology"`
	}
	if err := json.Unmarshal(row.Data, &stored); err != nil {
		return topologySnapshot{}, fmt.Errorf("decode topology record: %w", err)
	}
	compactStandby := stored.StickyMotionPageStandby != nil
	compact := stored.StickyMotionPage != nil || compactStandby
	if compact != s.stickyMotionPage || compactStandby != s.hasStickyMotionPageStandby() ||
		(compact && !compactStandby && s.placementWriteFence.Revision > 0 && row.Revision != s.placementWriteFence.Revision) {
		return topologySnapshot{}, ErrPlacementMode
	}
	live := stored.topologyRecord
	var payload json.RawMessage
	for _, candidate := range [...]json.RawMessage{stored.Kinematic, stored.Sticky, stored.StickyGeometry, stored.StickyGeometryStandby,
		stored.StickyResize, stored.StickyResizeStandby, stored.StickyBalance, stored.StickyBalanceStandby,
		stored.StickyMotionPage, stored.StickyMotionPageStandby} {
		if candidate == nil {
			continue
		}
		if payload != nil {
			return topologySnapshot{}, errors.New("mixed stored topology formats")
		}
		payload = candidate
	}
	if payload != nil {
		if live.Version != 0 || live.Admission != nil || len(live.MotionBarriers) != 0 || live.StickyOwnership {
			return topologySnapshot{}, errors.New("mixed stored topology formats")
		}
		live = topologyRecord{}
		if err := json.Unmarshal(payload, &live); err != nil {
			return topologySnapshot{}, fmt.Errorf("decode versioned topology record: %w", err)
		}
	}
	if live.Version == 0 || live.GeometryVersion > live.Version || row.Revision <= 0 || len(live.Assignments) == 0 || !live.Bounds.Valid() {
		return topologySnapshot{}, errors.New("invalid stored topology")
	}
	combined := stored.StickyGeometryStandby != nil || stored.StickyResizeStandby != nil || stored.StickyBalanceStandby != nil
	balance := stored.StickyBalance != nil || stored.StickyBalanceStandby != nil
	resize := balance || stored.StickyResize != nil || stored.StickyResizeStandby != nil
	mutable := combined || resize || stored.StickyGeometry != nil
	if stored.Sticky != nil || mutable || compact {
		validGeometry := live.EffectiveGeometryVersion() == 1
		if mutable {
			validGeometry = live.GeometryVersion > 0 && (combined || live.GeometryVersion == live.Version)
		}
		if !live.StickyOwnership || !validGeometry || live.Admission != nil ||
			len(live.Assignments) > mesh.MaxStickyAssignments ||
			(compact && !compactStandby && live.Version != 1) ||
			(live.Version == 1 && live.ChangeID != "") || (live.Version > 1 && !validName(live.ChangeID)) {
			return topologySnapshot{}, errors.New("invalid stored sticky topology")
		}
	} else if live.StickyOwnership || (stored.Kinematic != nil) != (len(live.MotionBarriers) != 0) {
		return topologySnapshot{}, errors.New("invalid stored motion barrier format")
	}
	if compactStandby {
		// The descriptor is immutable. A published successor can change the
		// active member of a Cell, and must retain the admitted geometry.
		marker := s.placementWriteFence.Revision
		if !s.stickyStandby.authorizes(live.Topology) ||
			(marker > 0 && (row.Revision < marker || (row.Revision == marker) != (live.Version == 1))) {
			return topologySnapshot{}, ErrPlacementMode
		}
	}
	motion, err := s.compileStoredMotion(live.Topology)
	if err != nil {
		return topologySnapshot{}, err
	}
	if a := live.Admission; a != nil {
		if !validName(a.ChangeID) {
			return topologySnapshot{}, errors.New("invalid topology admission change")
		}
		for _, cell := range a.FrozenCells {
			if !validName(string(cell)) {
				return topologySnapshot{}, errors.New("invalid frozen cell name")
			}
		}
	}
	return topologySnapshot{Topology: live.Topology, revision: row.Revision, admission: live.Admission, motion: motion,
		stickyGeometry: mutable, stickyGeometryStandby: combined, stickyResize: resize, stickyBalance: balance, stickyMotionPage: compact}, nil
}

func (s *Store) compileStoredMotion(topology mesh.Topology) (movement.Constraint, error) {
	boxes := topology.MotionBarriers
	if len(boxes) == 0 {
		return nil, nil
	}
	// The cache only avoids compiling the exact values already read. A
	// restored store can reuse a revision that once represented other rules.
	if cached := s.topologyMotion.Load(); cached != nil && cached.world == topology.Bounds && slices.Equal(cached.boxes, boxes) {
		return cached.rule, nil
	}
	rule, err := movement.NewBarriers(topology.Bounds, boxes)
	if err != nil {
		return nil, fmt.Errorf("decode motion barriers: %w", err)
	}
	canonical := rule.Bounds()
	if !slices.Equal(boxes, canonical) {
		return nil, errors.New("stored motion barriers are not canonical")
	}
	s.topologyMotion.Store(&compiledTopologyMotion{world: topology.Bounds, boxes: canonical, rule: rule})
	return rule, nil
}

// Topology loads the committed layout from the authority backend.
func (s *Store) Topology(ctx context.Context) (mesh.Topology, error) {
	live, err := s.topologyAt(ctx)
	if err == nil && live.revision == 0 {
		err = ErrNotFound
	}
	return live.Topology, err
}

// TopologyState is the published layout with its internal data-plane fence.
// The revision changes when admission changes, even if the routing version
// remains stable.
type TopologyState struct {
	Topology    mesh.Topology
	Revision    int64
	FrozenCells []foundation.CellID
}

func (s *Store) TopologyState(ctx context.Context) (TopologyState, error) {
	live, err := s.topologyAt(ctx)
	if err != nil {
		return TopologyState{}, err
	}
	if live.revision == 0 {
		return TopologyState{}, ErrNotFound
	}
	return live.state(), nil
}

func (live topologySnapshot) state() TopologyState {
	state := TopologyState{Topology: live.Topology, Revision: live.revision}
	if live.admission != nil {
		state.FrozenCells = live.admission.FrozenCells
	}
	return state
}

func (s *Store) topologyCheck(live topologySnapshot) authoritykv.Check {
	return authoritykv.Check{Key: s.topologyKey(), Revision: live.revision}
}

func (live topologySnapshot) authorityAssignment(node foundation.NodeID, cell foundation.CellID) (mesh.Assignment, bool) {
	for _, a := range live.Assignments {
		if a.Cell == cell && a.Node == node {
			return a, true
		}
	}
	return mesh.Assignment{}, false
}

func (live topologySnapshot) allows(node foundation.NodeID, cell foundation.CellID, position foundation.Vec2) bool {
	if live.StickyOwnership {
		_, assigned := live.authorityAssignment(node, cell)
		return assigned && live.Bounds.Owns(position)
	}
	_, matches := live.coupledPlacement(node, cell, position)
	return matches
}

func (live topologySnapshot) allowsMigration(record Record, migration Migration) bool {
	return (live.revision == 0 || migration.GeometryVersion == live.EffectiveGeometryVersion()) &&
		live.allows(record.Authority.Node, record.Authority.Cell, record.State.Position) &&
		live.allows(migration.Target.Node, migration.TargetCell, migration.Destination.Position)
}

// migrationTargetReplaced detects an owner-only change for an existing
// destination. It is a recovery hint; abort still compares both member fences.
func (live topologySnapshot) migrationTargetReplaced(record Record, migration Migration) bool {
	if migration.GeometryVersion != live.EffectiveGeometryVersion() ||
		!live.allows(record.Authority.Node, record.Authority.Cell, record.State.Position) {
		return false
	}
	for _, a := range live.Assignments {
		if a.Cell == migration.TargetCell && a.Node != migration.Target.Node {
			bounds := a.Bounds
			if live.StickyOwnership {
				bounds = live.Bounds
			}
			return bounds.Owns(migration.Destination.Position)
		}
	}
	return false
}

func canonicalTopology(t *mesh.Topology) {
	t.Assignments = slices.Clone(t.Assignments)
	slices.SortFunc(t.Assignments, func(a, b mesh.Assignment) int {
		return cmp.Compare(a.Cell, b.Cell)
	})
}

func topologyNamesValid(assignments []mesh.Assignment) bool {
	for _, a := range assignments {
		if !validName(string(a.Node)) || !validName(string(a.Cell)) {
			return false
		}
	}
	return true
}

// EnsureTopology installs the initial layout once. Existing layouts win on restart;
// configured geometry can be stale, but its world bounds must still agree.
func (s *Store) EnsureTopology(ctx context.Context, bounds foundation.Bounds, assignments []mesh.Assignment) (mesh.Topology, error) {
	return s.EnsureTopologyWithMotion(ctx, bounds, assignments, nil)
}

// EnsureTopologyWithMotion installs immutable fixed-step barriers with the
// initial layout. Every caller must agree with the stored world bounds and
// canonical barriers, including on restart after an uncertain write.
func (s *Store) EnsureTopologyWithMotion(ctx context.Context, bounds foundation.Bounds,
	assignments []mesh.Assignment, barriers []foundation.Bounds,
) (mesh.Topology, error) {
	base, err := initialTopology(mesh.Topology{Bounds: bounds, Assignments: assignments, MotionBarriers: barriers})
	if err != nil {
		return mesh.Topology{}, err
	}
	checkExisting := func(topology mesh.Topology) error {
		if topology.StickyOwnership {
			return ErrPlacementMode
		}
		if topology.Bounds != bounds {
			return ErrConflict
		}
		if !slices.Equal(topology.MotionBarriers, base.MotionBarriers) {
			return fmt.Errorf("%w: motion barriers differ from durable topology", ErrConflict)
		}
		return nil
	}
	write, err := s.topologyWrite(base)
	if err != nil {
		return mesh.Topology{}, err
	}
	// For migration of a pre-topology world, require every live record to
	// match the initial assignment and compare the whole bootstrap snapshot.
	bootstrap := topologySnapshot{Topology: base, revision: 1}
	for {
		if err := ctx.Err(); err != nil {
			return mesh.Topology{}, err
		}
		live, err := s.topologyAt(ctx)
		if err != nil {
			return mesh.Topology{}, err
		}
		if live.revision != 0 {
			if err := checkExisting(live.Topology); err != nil {
				return mesh.Topology{}, err
			}
			return live.Topology, nil
		}
		highWater, err := s.checkAt(ctx, s.nextIDKey())
		if err != nil {
			return mesh.Topology{}, err
		}
		records, err := s.List(ctx)
		if err != nil {
			return mesh.Topology{}, err
		}
		if len(base.MotionBarriers) != 0 && (highWater.Revision != 0 || len(records) != 0) {
			return mesh.Topology{}, fmt.Errorf("%w: motion barriers require a new world", ErrConflict)
		}
		checks := []authoritykv.Check{s.topologyCheck(live), highWater}
		for _, r := range records {
			if r.Deleted {
				continue
			}
			if !bootstrap.allows(r.Authority.Node, r.Authority.Cell, r.State.Position) ||
				(inProgress(r.Migration) && !bootstrap.allowsMigration(r, *r.Migration)) {
				return mesh.Topology{}, ErrConflict
			}
			checks = append(checks, s.recordCheck(r))
		}
		writes := []authoritykv.Write{write}
		var ok bool
		if len(records) == 0 && highWater.Revision == 0 {
			ok, err = s.commitInitialTopology(ctx, checks, writes, base.Version)
		} else {
			ok, err = s.commitTopology(ctx, checks, writes)
		}
		if errors.Is(err, authoritykv.ErrResultUnknown) {
			if current, readErr := s.Topology(ctx); readErr == nil {
				if err := checkExisting(current); err != nil {
					return mesh.Topology{}, err
				}
				return current, nil
			}
		}
		if err != nil {
			return mesh.Topology{}, err
		}
		if ok {
			return base, nil
		}
	}
}

// InitialTopologyCommit is local evidence that this store acknowledged
// installing the first durable topology for an empty namespace.
type InitialTopologyCommit struct {
	At       time.Time
	Revision int64
	Version  uint64
}

// TakeInitialTopologyCommit transfers the one-shot startup evidence.
func (s *Store) TakeInitialTopologyCommit() *InitialTopologyCommit {
	return s.initialTopologyCommit.Swap(nil)
}

func (s *Store) commitInitialTopology(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write,
	version uint64,
) (bool, error) {
	if err := s.checkTopologyPageBudget(checks, writes, false); err != nil {
		return false, err
	}
	applied, revision, err := s.transactRevision(ctx, checks, nil, writes)
	if err == nil && applied {
		s.initialTopologyCommit.Store(&InitialTopologyCommit{At: time.Now().UTC(), Revision: revision, Version: version})
	}
	return applied, err
}

func initialTopology(requested mesh.Topology) (mesh.Topology, error) {
	base := mesh.Topology{
		Version: 1, GeometryVersion: 1, Bounds: requested.Bounds, Assignments: requested.Assignments,
		ChangedAt: time.Now().UTC(), StickyOwnership: requested.StickyOwnership,
	}
	if len(requested.MotionBarriers) != 0 {
		compiled, err := movement.NewBarriers(base.Bounds, requested.MotionBarriers)
		if err != nil {
			return mesh.Topology{}, fmt.Errorf("%w: %w", ErrConflict, err)
		}
		base.MotionBarriers = compiled.Bounds()
	}
	canonicalTopology(&base)
	if _, err := base.Layout(); err != nil {
		return mesh.Topology{}, fmt.Errorf("%w: %w", ErrConflict, err)
	}
	if !topologyNamesValid(base.Assignments) {
		return mesh.Topology{}, ErrConflict
	}
	return base, nil
}

type topologyReceipt struct {
	ExpectedVersion uint64             `json:"expected_version"`
	Result          mesh.Topology      `json:"result"`
	FailedNode      foundation.NodeID  `json:"failed_node,omitempty"`
	Canceled        bool               `json:"canceled,omitempty"`
	RequestDigest   string             `json:"request_digest,omitempty"`
	Retargets       []geometryRetarget `json:"retargets,omitempty"`
	EarlyFence      *standbyProbeFence `json:"early_fence,omitempty"`
}

// ApplyFailover stages and publishes a same-cell replacement. An interrupted
// attempt leaves its original plan resumable by the next target incarnation.
func (s *Store) ApplyFailover(ctx context.Context, plan mesh.TopologyPlan,
	failed foundation.NodeID, replacement mesh.Identity,
) (mesh.Topology, error) {
	return s.runStandbyRecovery(ctx, plan, failed, replacement, nil)
}

func (s *Store) applyTopology(ctx context.Context, plan mesh.TopologyPlan, balanceAdmission ...authoritykv.Check) (mesh.Topology, error) {
	if !validTopologyPlan(plan) {
		return mesh.Topology{}, ErrConflict
	}
	proposed := mesh.Topology{
		Version: plan.ExpectedVersion + 1, ChangeID: plan.ID,
		Assignments: plan.Assignments,
	}
	canonicalTopology(&proposed)
	plan.Assignments = proposed.Assignments
	live, err := s.topologyAt(ctx)
	if err != nil {
		return mesh.Topology{}, err
	}
	if live.StickyOwnership {
		return mesh.Topology{}, ErrStickyFixedLayout
	}
	// Read the receipt after the layout. A concurrent duplicate may have
	// committed just before our layout read, leaving a newer version.
	if prior, found, err := s.replayTopology(ctx, plan, ""); err != nil || found {
		return prior, err
	}
	if live.revision == 0 {
		return mesh.Topology{}, ErrNotFound
	}
	if live.Version != plan.ExpectedVersion {
		return mesh.Topology{}, ErrConflict
	}
	if live.admission != nil {
		return mesh.Topology{}, ErrFrozen
	}
	geometry, err := makeGeometryLayout(live.Topology, plan)
	if err != nil {
		return mesh.Topology{}, err
	}
	proposed = geometry.next

	highWater, err := s.checkAt(ctx, s.nextIDKey())
	if err != nil {
		return mesh.Topology{}, err
	}
	// Read the migration sentinel before taking the entity snapshot. A Begin
	// from any cell after this read must invalidate the transaction.
	barrier, err := s.checkAt(ctx, s.migrationBarrierKey())
	if err != nil {
		return mesh.Topology{}, err
	}
	reservation, err := s.checkAt(ctx, s.standbyRecoveryKey())
	if err != nil {
		return mesh.Topology{}, err
	}
	if reservation.Revision != 0 {
		return mesh.Topology{}, ErrFrozen
	}
	checks := []authoritykv.Check{s.topologyCheck(live), highWater, barrier, {Key: s.topologyReceiptKey(plan.ID)}, reservation}
	currentMembers, memberChecks, err := s.geometryMembers(ctx, geometry.targets)
	if err != nil {
		return mesh.Topology{}, err
	}
	checks = append(checks, memberChecks...)
	checks, err = addTopologyAdmissionChecks(checks, balanceAdmission)
	if err != nil {
		return mesh.Topology{}, err
	}
	members := make(map[foundation.CellID]mesh.Member, len(currentMembers))
	for _, member := range currentMembers {
		members[member.Cell] = member
	}
	oldByCell := make(map[foundation.CellID]mesh.Assignment, len(live.Assignments))
	for _, a := range live.Assignments {
		oldByCell[a.Cell] = a
	}
	// The optimistic path must also bound its storage scan. An incomplete
	// canonical page cannot prove that there are no in-flight migrations.
	rows, more, err := authoritykv.ReadPage(ctx, s.kv, s.prefix+"records/", "", maxTopologyOperations)
	if err != nil {
		return mesh.Topology{}, err
	}
	if more {
		return mesh.Topology{}, ErrTopologyLimit
	}
	proposed.ChangedAt = time.Now().UTC()
	topWrite, err := s.topologyWrite(proposed)
	if err != nil {
		return mesh.Topology{}, err
	}
	receipt, err := json.Marshal(topologyReceipt{ExpectedVersion: plan.ExpectedVersion, Result: proposed})
	if err != nil {
		return mesh.Topology{}, err
	}
	writes := []authoritykv.Write{topWrite, {Key: s.topologyReceiptKey(plan.ID), Data: receipt}}
	pending := false
	for _, row := range rows {
		r, err := s.decodeTopologyRecord(row)
		if err != nil {
			return mesh.Topology{}, err
		}
		if r.Deleted {
			continue
		}
		pending = pending || inProgress(r.Migration)
		old, found := oldByCell[r.Authority.Cell]
		if !found || old.Node != r.Authority.Node || !old.Bounds.Owns(r.State.Position) {
			return mesh.Topology{}, ErrConflict
		}
		if !slices.Contains(geometry.frozen, old.Cell) {
			continue
		}
		// Compare every entity from changed cells, including those whose
		// position remains local in this snapshot. A concurrent Move can
		// otherwise change whether it needs to move during the update.
		checks = append(checks, s.recordCheck(r))
		destination, found := geometry.partition.Locate(r.State.Position)
		if !found {
			return mesh.Topology{}, ErrConflict
		}
		member, found := members[destination]
		if !found {
			return mesh.Topology{}, ErrConflict
		}
		if member.Node != r.Authority.Node || member.Cell != r.Authority.Cell {
			if r.Authority.Epoch == math.MaxUint64 {
				return mesh.Topology{}, ErrConflict
			}
			fencing, err := newFence()
			if err != nil {
				return mesh.Topology{}, err
			}
			before := workTargets(r)
			r.Authority = assign(r.Authority.Entity, r.Authority.Epoch+1, member)
			r.Fencing = fencing
			data, err := json.Marshal(r)
			if err != nil {
				return mesh.Topology{}, err
			}
			writes, err = s.appendCanonicalWork(ctx, &checks, writes, before, r)
			if err != nil {
				return mesh.Topology{}, err
			}
			writes = append(writes, authoritykv.Write{Key: s.recordKey(r.Authority.Entity), Data: data})
		}
		if len(checks)+len(writes) > maxTopologyOperations {
			return mesh.Topology{}, ErrTopologyLimit
		}
	}

	if err := topologyBudget(checks, writes); err != nil {
		return mesh.Topology{}, err
	}
	if pending {
		return mesh.Topology{}, ErrFrozen
	}
	ok, err := s.transact(ctx, checks, writes)
	if ok && err == nil {
		return proposed, nil
	}
	if err != nil && !errors.Is(err, authoritykv.ErrResultUnknown) {
		return mesh.Topology{}, err
	}
	prior, found, readErr := s.replayTopology(ctx, plan, "")
	if found {
		return prior, readErr
	}
	if readErr != nil {
		return mesh.Topology{}, errors.Join(err, readErr)
	}
	if err != nil {
		return mesh.Topology{}, err
	}
	return mesh.Topology{}, ErrConflict
}

func standbyCell(live, proposed mesh.Topology, failed, replacement foundation.NodeID) (foundation.CellID, error) {
	if len(live.Assignments) != len(proposed.Assignments) {
		return "", ErrConflict
	}
	var cell foundation.CellID
	// Both layouts are stored and proposed in canonical Cell order.
	for i, old := range live.Assignments {
		next := proposed.Assignments[i]
		if old.Node == failed {
			if next.Node != replacement {
				return "", ErrConflict
			}
			cell = old.Cell
			old.Node, old.Zone = next.Node, next.Zone
		}
		if old != next {
			return "", ErrConflict
		}
	}
	if cell == "" {
		return "", ErrConflict
	}
	return cell, nil
}

func (s *Store) checkAt(ctx context.Context, key string) (authoritykv.Check, error) {
	row, found, err := s.kv.Get(ctx, key)
	check := authoritykv.Check{Key: key}
	if found {
		check.Revision = row.Revision
	}
	return check, err
}

func (s *Store) replayTopology(ctx context.Context, plan mesh.TopologyPlan, failed foundation.NodeID) (mesh.Topology, bool, error) {
	receipt, found, err := s.readTopologyReceipt(ctx, plan.ID)
	if err != nil || !found {
		return mesh.Topology{}, found, err
	}
	if receipt.ExpectedVersion != plan.ExpectedVersion || receipt.Result.ChangeID != plan.ID || receipt.FailedNode != failed {
		return mesh.Topology{}, true, ErrConflict
	}
	if receipt.RequestDigest != "" {
		digest, err := topologyAssignmentsDigest(plan.Assignments)
		if err != nil || digest != receipt.RequestDigest {
			return mesh.Topology{}, true, ErrConflict
		}
	} else if !slices.Equal(receipt.Result.Assignments, plan.Assignments) {
		return mesh.Topology{}, true, ErrConflict
	}
	if receipt.Canceled {
		return mesh.Topology{}, true, ErrTopologyCanceled
	}
	return receipt.Result, true, nil
}

// InspectTopologyReceipt reads the durable publication for one known
// operation. In-progress plans have no published receipt.
func (s *Store) InspectTopologyReceipt(ctx context.Context, id string) (mesh.Topology, bool, error) {
	if !validName(id) {
		return mesh.Topology{}, false, ErrConflict
	}
	receipt, found, err := s.readTopologyReceipt(ctx, id)
	if err != nil || !found {
		return mesh.Topology{}, found, err
	}
	if receipt.Canceled {
		return mesh.Topology{}, true, ErrTopologyCanceled
	}
	return receipt.Result, true, nil
}

func (s *Store) readTopologyReceipt(ctx context.Context, id string) (topologyReceipt, bool, error) {
	var receipt topologyReceipt
	value, found, err := s.kv.Get(ctx, s.topologyReceiptKey(id))
	if err != nil || !found {
		return receipt, found, err
	}
	if err := json.Unmarshal(value.Data, &receipt); err != nil {
		return topologyReceipt{}, true, fmt.Errorf("decode topology change receipt: %w", err)
	}
	return receipt, true, nil
}

func (s *Store) topologyWrite(t mesh.Topology) (authoritykv.Write, error) {
	return s.topologyRecordWrite(t, nil)
}

func (s *Store) topologyRecordWrite(t mesh.Topology, admission *topologyAdmission) (authoritykv.Write, error) {
	live := topologyRecord{Topology: t, Admission: admission}
	var data []byte
	var err error
	if s.hasStickyMotionPageStandby() {
		if admission != nil || t.Version == 0 || !s.stickyStandby.authorizes(t) ||
			(t.Version == 1 && t.ChangeID != "") || (t.Version > 1 && !validName(t.ChangeID)) {
			return authoritykv.Write{}, ErrPlacementMode
		}
		data, err = json.Marshal(stickyMotionPageStandbyTopologyRecord{Topology: live})
	} else if s.stickyMotionPage {
		if !t.StickyOwnership || t.Version != 1 || t.EffectiveGeometryVersion() != 1 || admission != nil || t.ChangeID != "" {
			return authoritykv.Write{}, ErrPlacementMode
		}
		data, err = json.Marshal(stickyMotionPageTopologyRecord{Topology: live})
	} else if t.StickyOwnership && s.stickyBalanceEnabled && s.hasStickyGeometryStandby() {
		data, err = json.Marshal(stickyBalanceStandbyTopologyRecord{Topology: live})
	} else if t.StickyOwnership && s.stickyBalanceEnabled {
		data, err = json.Marshal(stickyBalanceTopologyRecord{Topology: live})
	} else if t.StickyOwnership && s.stickyResize && s.hasStickyGeometryStandby() {
		data, err = json.Marshal(stickyResizeStandbyTopologyRecord{Topology: live})
	} else if t.StickyOwnership && s.stickyResize {
		data, err = json.Marshal(stickyResizeTopologyRecord{Topology: live})
	} else if t.StickyOwnership && s.hasStickyGeometryStandby() {
		data, err = json.Marshal(stickyGeometryStandbyTopologyRecord{Topology: live})
	} else if t.StickyOwnership && s.stickyGeometry {
		data, err = json.Marshal(stickyGeometryTopologyRecord{Topology: live})
	} else if t.StickyOwnership {
		data, err = json.Marshal(stickyTopologyRecord{Topology: live})
	} else if len(t.MotionBarriers) == 0 {
		data, err = json.Marshal(live)
	} else {
		// The legacy reader requires a nonzero top-level version. A
		// rules-aware world must fence old binaries before any write.
		data, err = json.Marshal(kinematicTopologyRecord{Topology: live})
	}
	return authoritykv.Write{Key: s.topologyKey(), Data: data}, err
}

// The limits leave room for gateway encoding and for the ordinary etcd
// defaults of 128 operations and a 1.5 MiB request.
func (s *Store) commitTopology(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	return s.commitTopologyPage(ctx, checks, writes, false)
}

func topologyBudget(checks []authoritykv.Check, writes []authoritykv.Write, stamps ...authoritykv.Write) error {
	if len(checks)+len(writes)+len(stamps) > maxTopologyOperations {
		return ErrTopologyLimit
	}
	return topologyByteBudget(checks, writes, stamps...)
}

func topologyByteBudget(checks []authoritykv.Check, writes []authoritykv.Write, stamps ...authoritykv.Write) error {
	remaining := maxTopologyBytes
	for _, check := range checks {
		remaining -= len(check.Key)
		if remaining < 0 {
			return ErrTopologyLimit
		}
	}
	for _, write := range writes {
		remaining -= len(write.Key)
		if len(write.Data) > remaining {
			return ErrTopologyLimit
		}
		remaining -= len(write.Data)
	}
	for _, stamp := range stamps {
		remaining -= len(stamp.Key) + len(stamp.Data)
		if remaining < 0 {
			return ErrTopologyLimit
		}
	}
	return nil
}

// commitTopologyPage can delegate the size check of an isolated record to the
// backend. Operators can store individual records above the batch budget.
func (s *Store) commitTopologyPage(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write,
	singleRecord bool,
) (bool, error) {
	if err := s.checkTopologyPageBudget(checks, writes, singleRecord); err != nil {
		return false, err
	}
	return s.transact(ctx, checks, writes)
}

func (s *Store) checkTopologyPageBudget(checks []authoritykv.Check, writes []authoritykv.Write, singleRecord bool) error {
	stamps, err := s.workRosterStampWrites(writes)
	if err != nil {
		return err
	}
	err = topologyBudget(checks, writes, stamps...)
	if err != nil && (!singleRecord || len(checks)+len(writes)+len(stamps) > maxTopologyOperations) {
		return err
	}
	return nil
}
