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
	"distributed_world_engine/protocol/mesh"
)

const stickyGeometryMode = "sticky-geometry-v1"

// OpenStickyGeometryTopology opens an experimental, separately provisioned
// namespace whose boundary edits preserve every Cell and assigned owner.
func OpenStickyGeometryTopology(ctx context.Context, kv authoritykv.Store, namespace string, requested mesh.Topology) (*Store, error) {
	return openStickyTopology(ctx, kv, namespace, requested, nil, true)
}

func stickyGeometryMarker(base mesh.Topology) ([]byte, error) {
	base.ChangedAt = time.Time{}
	return json.Marshal(struct {
		Mode    string        `json:"mode"`
		Initial mesh.Topology `json:"initial"`
	}{Mode: stickyGeometryMode, Initial: base})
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
// retargeting canonical records. The current member revision for every
// assignment participates in the publication CAS.
func (s *Store) ApplyStickyGeometry(ctx context.Context, plan mesh.TopologyPlan) (mesh.Topology, error) {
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
	if !live.stickyGeometry || live.Version != plan.ExpectedVersion ||
		!sameStickyOwners(live.Assignments, proposed.Assignments) || slices.Equal(live.Assignments, proposed.Assignments) {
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
	receiptKey := s.topologyReceiptKey(plan.ID)
	checks := []authoritykv.Check{s.topologyCheck(live), {Key: slot}, {Key: staged}, {Key: standby}, {Key: receiptKey}}
	for _, a := range live.Assignments {
		member, value, err := s.readMemberValue(ctx, reads.get, a.Node)
		if err != nil {
			return mesh.Topology{}, err
		}
		if value.Revision == 0 || member.Cell != a.Cell {
			return mesh.Topology{}, ErrNoMember
		}
		checks = append(checks, authoritykv.Check{Key: value.Key, Revision: value.Revision})
	}
	topology, err := s.topologyWrite(proposed)
	if err != nil {
		return mesh.Topology{}, err
	}
	receipt, err := json.Marshal(topologyReceipt{ExpectedVersion: plan.ExpectedVersion, Result: proposed})
	if err != nil {
		return mesh.Topology{}, err
	}
	ok, err := s.commitTopology(ctx, checks, []authoritykv.Write{topology, {Key: receiptKey, Data: receipt}})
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
