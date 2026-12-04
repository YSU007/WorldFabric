package authority

import (
	"bytes"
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

const stickyGeometryMode = "sticky-geometry-v1"

// ErrStickyMergeNotDrained indicates that a Cell being removed still has
// durable authority or recovery work assigned to its owner.
var ErrStickyMergeNotDrained = errors.New("sticky merge requires the removed owner's work partition to be empty")

// OpenStickyGeometryTopology opens an experimental, separately provisioned
// namespace whose boundary edits preserve every Cell and assigned owner.
func OpenStickyGeometryTopology(ctx context.Context, kv authoritykv.Store, namespace string, requested mesh.Topology) (*Store, error) {
	return openStickyTopology(ctx, kv, namespace, requested, nil, editableStickyTopology)
}

func stickyLayoutMarker(mode string, base mesh.Topology) ([]byte, error) {
	base.ChangedAt = time.Time{}
	return json.Marshal(struct {
		Mode    string        `json:"mode"`
		Initial mesh.Topology `json:"initial"`
	}{Mode: mode, Initial: base})
}

func sameStickyOwners(a, b []mesh.Assignment) bool {
	if len(a) != len(b) {
		return false
	}
	for i, original := range a {
		candidate := b[i]
		if candidate.Cell != original.Cell || candidate.Node != original.Node || candidate.Zone != original.Zone {
			return false
		}
	}
	return true
}

// ApplyStickyGeometry atomically edits rectangular boundaries without
// retargeting canonical records. Resize namespaces also permit a split
// or a drained merge. Member revisions of the proposed assignments
// participate in the publication CAS.
func (s *Store) ApplyStickyGeometry(ctx context.Context, plan mesh.TopologyPlan) (mesh.Topology, error) {
	return s.applyStickyGeometry(ctx, plan, 0, nil, nil)
}

// applyStickyGeometry optionally includes the durable balance action in the
// exact topology, receipt, membership and migration-barrier transaction.
func (s *Store) applyStickyGeometry(ctx context.Context, plan mesh.TopologyPlan, balanceRevision int64,
	extraChecks []authoritykv.Check, extraWrites []authoritykv.Write,
) (mesh.Topology, error) {
	if !s.stickyGeometry {
		return mesh.Topology{}, ErrStickyFixedLayout
	}
	if !validName(plan.ID) || plan.ExpectedVersion == 0 || plan.ExpectedVersion == math.MaxUint64 || plan.Staged ||
		len(plan.Assignments) == 0 || len(plan.Assignments) > mesh.MaxStickyAssignments || !topologyNamesValid(plan.Assignments) {
		return mesh.Topology{}, ErrConflict
	}
	proposed := mesh.Topology{Assignments: plan.Assignments}
	canonicalTopology(&proposed)
	plan.Assignments = proposed.Assignments

	slot, staged, standby := s.stickyOffloadKey(), s.geometryKey(), s.standbyRecoveryKey()
	keys := []string{s.topologyKey(), slot, staged, standby}
	balanceKey := s.stickyBalanceKey()
	if s.stickyBalanceEnabled {
		keys = append(keys, balanceKey)
	}
	barrier := s.migrationBarrierKey()
	if s.stickyResize {
		// The empty slot and the Begin generation must be from the same
		// snapshot. An offload can reserve the slot and complete before CAS.
		keys = append(keys, barrier)
	}
	owners := make(map[foundation.NodeID]struct{}, len(plan.Assignments))
	for _, assignment := range plan.Assignments {
		if _, duplicate := owners[assignment.Node]; duplicate {
			return mesh.Topology{}, ErrConflict
		}
		owners[assignment.Node] = struct{}{}
		keys = append(keys, s.memberKey(assignment.Node))
	}
	reads := exactRead{kv: s.kv}
	if err := reads.load(ctx, keys...); err != nil {
		return mesh.Topology{}, err
	}
	if len(reads.values) != len(keys) {
		return mesh.Topology{}, ErrPlacementSnapshot
	}
	live, err := s.readTopology(ctx, reads.get)
	if err != nil {
		return mesh.Topology{}, err
	}
	if prior, found, err := s.replayTopology(ctx, plan, ""); err != nil || found {
		return prior, err
	}
	if !live.stickyGeometry || live.stickyResize != s.stickyResize || live.stickyBalance != s.stickyBalanceEnabled ||
		live.Version != plan.ExpectedVersion {
		return mesh.Topology{}, ErrConflict
	}
	if !s.stickyResize && (!sameStickyOwners(live.Assignments, proposed.Assignments) ||
		slices.Equal(live.Assignments, proposed.Assignments)) {
		return mesh.Topology{}, ErrConflict
	}
	if reads.values[slot].Revision != 0 || reads.values[staged].Revision != 0 || reads.values[standby].Revision != 0 {
		return mesh.Topology{}, ErrFrozen
	}
	proposed.Version = live.Version + 1
	proposed.GeometryVersion = live.EffectiveGeometryVersion() + 1
	proposed.StickyOwnership = true
	proposed.ChangeID = plan.ID
	proposed.Bounds, proposed.MotionBarriers = live.Bounds, live.MotionBarriers
	proposed.ChangedAt = time.Now().UTC()
	if _, err := proposed.Layout(); err != nil {
		return mesh.Topology{}, fmt.Errorf("%w: %w", ErrConflict, err)
	}
	var added, removed *mesh.Assignment
	if s.stickyResize {
		added, removed, err = validateStickyResizeShape(live.Topology, proposed)
		if err != nil {
			return mesh.Topology{}, err
		}
		if s.stickyStandby != nil && !s.stickyStandby.authorizes(proposed) {
			return mesh.Topology{}, ErrFenced
		}
	}
	receiptKey := s.topologyReceiptKey(plan.ID)
	checks := []authoritykv.Check{s.topologyCheck(live), {Key: slot}, {Key: staged}, {Key: standby}, {Key: receiptKey}}
	if s.stickyBalanceEnabled {
		if reads.values[balanceKey].Revision != balanceRevision {
			return mesh.Topology{}, ErrFrozen
		}
		checks = append(checks, authoritykv.Check{Key: balanceKey, Revision: balanceRevision})
	}
	for _, a := range proposed.Assignments {
		member, value, err := s.readMemberValue(ctx, reads.get, a.Node)
		if err != nil {
			return mesh.Topology{}, err
		}
		if value.Revision == 0 || member.Cell != a.Cell {
			return mesh.Topology{}, ErrNoMember
		}
		checks = append(checks, authoritykv.Check{Key: value.Key, Revision: value.Revision})
	}
	if added != nil {
		admission, revision, err := s.readNodeAdmission(ctx, s.kv.Get, added.Node)
		if err != nil {
			return mesh.Topology{}, err
		}
		if revision == 0 || admission.Retired || admission.Cell != added.Cell || admission.Zone != added.Zone {
			return mesh.Topology{}, ErrFenced
		}
		checks = append(checks, authoritykv.Check{Key: s.nodeAdmissionKey(added.Node), Revision: revision})
	}
	if removed != nil {
		checks = append(checks, authoritykv.Check{Key: barrier, Revision: reads.values[barrier].Revision})
		checks, err = s.checkStickyMergeDrained(ctx, checks, removed.Node)
		if err != nil {
			return mesh.Topology{}, err
		}
	}
	topology, err := s.topologyWrite(proposed)
	if err != nil {
		return mesh.Topology{}, err
	}
	receipt, err := json.Marshal(topologyReceipt{ExpectedVersion: plan.ExpectedVersion, Result: proposed})
	if err != nil {
		return mesh.Topology{}, err
	}
	checks, err = addTopologyAdmissionChecks(checks, extraChecks)
	if err != nil {
		return mesh.Topology{}, err
	}
	writes := []authoritykv.Write{topology, {Key: receiptKey, Data: receipt}}
	ok, err := s.commitGeometryPublication(ctx, checks, append(writes, extraWrites...), proposed,
		runtimeevents.GeometryPublication{PreviousVersion: live.Version, Sticky: true})
	if ok && err == nil {
		return proposed, nil
	}
	if err == nil || errors.Is(err, authoritykv.ErrResultUnknown) {
		prior, found, readErr := s.replayTopology(ctx, plan, "")
		if found {
			return prior, readErr
		}
		if readErr != nil {
			return mesh.Topology{}, errors.Join(err, readErr)
		}
		if err == nil {
			err = ErrConflict
		}
	}
	return mesh.Topology{}, err
}

func (s *Store) checkStickyMergeDrained(ctx context.Context, checks []authoritykv.Check, node foundation.NodeID) ([]authoritykv.Check, error) {
	schema, mode, err := s.workSchema(ctx)
	if err != nil {
		return nil, err
	}
	if rebuildingWorkSchema(mode) {
		return nil, ErrWorkIndexUpgrade
	}
	if !deployedWorkSchema(mode) {
		return nil, ErrWorkIndexRequired
	}
	checks = append(checks, schema)
	// Creation installs its sequence and owner key together.
	sequence, err := s.checkAt(ctx, s.nextIDKey())
	if err != nil {
		return nil, err
	}
	checks = append(checks, sequence)
	rows, more, err := authoritykv.ReadPage(ctx, s.kv, s.workPrefix(node), "", 1)
	if err != nil {
		return nil, err
	}
	if len(rows) != 0 {
		return nil, ErrStickyMergeNotDrained
	}
	if more {
		return nil, ErrPlacementSnapshot
	}
	return checks, nil
}

func (s *Store) stickyOffloadKey() string { return s.prefix + "sticky-geometry-offload" }

func stickyOffloadValue(id foundation.EntityID, migrationID string) []byte {
	return []byte(idPart(id) + "/" + part(migrationID))
}

// Complete a reserved scalar offload atomically with the canonical terminal
// record. A missing or different slot invalidates the completion.
func (s *Store) releaseStickyOffload(ctx context.Context, get readKey, id foundation.EntityID, migrationID string,
	checks *[]authoritykv.Check, writes *[]authoritykv.Write,
) error {
	key := s.stickyOffloadKey()
	value, found, err := get(ctx, key)
	if err != nil {
		return err
	}
	if !found || value.Revision <= 0 || !bytes.Equal(value.Data, stickyOffloadValue(id, migrationID)) {
		return ErrConflict
	}
	*checks = append(*checks, authoritykv.Check{Key: key, Revision: value.Revision})
	*writes = append(*writes, authoritykv.Write{Key: key, Delete: true})
	return nil
}
