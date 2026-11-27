package authority

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"unicode/utf8"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type geometryRetarget struct {
	Cell        foundation.CellID `json:"cell"`
	Failed      foundation.NodeID `json:"failed"`
	Replacement foundation.NodeID `json:"replacement"`
	Zone        string            `json:"zone,omitempty"`
}

// RetargetTopology changes a pending plan's target to an attached worker in
// the same cell. The plan's original intent and any earlier writes remain
// durable across the replacement. New authority stays frozen until publish.
func (s *Store) RetargetTopology(ctx context.Context, id string, failed, replacement foundation.NodeID, replacementZone string) error {
	if !validName(id) || !validName(string(failed)) || !validName(string(replacement)) ||
		failed == replacement || !utf8.ValidString(replacementZone) {
		return ErrConflict
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		change, revision, err := s.readGeometry(ctx)
		if err != nil {
			return err
		}
		if revision == 0 || change.Request.ID != id {
			return s.replayGeometryRetarget(ctx, id, failed, replacement, replacementZone)
		}
		if hasGeometryRetarget(change.Retargets, failed, replacement, replacementZone) {
			return nil
		}
		err = s.retargetGeometry(ctx, change, revision, failed, replacement, replacementZone)
		if errors.Is(err, errGeometryRetry) {
			continue
		}
		if errors.Is(err, authoritykv.ErrResultUnknown) {
			latest, _, readErr := s.readGeometry(ctx)
			if readErr == nil && latest.Request.ID == id && hasGeometryRetarget(latest.Retargets, failed, replacement, replacementZone) {
				return nil
			}
			if readErr == nil && latest.Request.ID != id {
				if replayErr := s.replayGeometryRetarget(ctx, id, failed, replacement, replacementZone); replayErr == nil {
					return nil
				}
			}
			return errors.Join(err, readErr)
		}
		return err
	}
}

func (s *Store) retargetGeometry(ctx context.Context, change geometryTransition, revision int64,
	failed, replacement foundation.NodeID, replacementZone string,
) error {
	live, err := s.topologyAt(ctx)
	if err != nil {
		return err
	}
	if live.admission == nil || live.admission.ChangeID != change.Request.ID ||
		live.Version != change.Request.ExpectedVersion {
		return errGeometryRetry
	}
	layout, err := geometryTargetLayout(live.Topology, change)
	if err != nil {
		return err
	}
	index := slices.IndexFunc(layout.targets, func(a mesh.Assignment) bool { return a.Node == failed })
	if index < 0 {
		return ErrConflict
	}
	cell := layout.targets[index].Cell
	layout.next.Assignments = slices.Clone(layout.next.Assignments)
	transition := geometryRetarget{Cell: cell, Failed: failed, Replacement: replacement, Zone: replacementZone}
	if err := layout.applyRetarget(live.Topology, transition); err != nil {
		return err
	}

	failedKey, replacementKey := s.memberKey(failed), s.memberKey(replacement)
	reads := exactRead{kv: s.kv}
	if err := reads.load(ctx, failedKey, replacementKey); err != nil {
		return err
	}
	if _, found, err := reads.get(ctx, failedKey); err != nil {
		return err
	} else if found {
		return ErrConflict
	}
	member, value, err := s.readMemberValue(ctx, reads.get, replacement)
	if err != nil {
		return err
	}
	if value.Revision == 0 {
		return ErrNoMember
	}
	if member.Cell != cell {
		return ErrFenced
	}

	change.Retargets = append(change.Retargets, transition)
	change.Scope, change.Cursor, change.Complete = 0, "", false
	if change.Phase != geometryDrain {
		if len(change.Targets) != len(layout.targets) || change.Targets[index].Node != failed ||
			change.Targets[index].Cell != cell {
			return ErrConflict
		}
		change.Targets[index] = member
		change.Phase = geometryPreflight
	}
	checks := []authoritykv.Check{
		s.topologyCheck(live), {Key: s.geometryKey(), Revision: revision},
		{Key: failedKey}, {Key: replacementKey, Revision: value.Revision},
	}
	if err := s.checkGeometryRetargetBudget(checks, change, layout, member); err != nil {
		return err
	}
	return s.writeGeometryProgress(ctx, checks, nil, change)
}

func (s *Store) replayGeometryRetarget(ctx context.Context, id string, failed, replacement foundation.NodeID, replacementZone string) error {
	receipt, found, err := s.readTopologyReceipt(ctx, id)
	if err != nil {
		return err
	}
	if !found {
		return ErrNotFound
	}
	if hasGeometryRetarget(receipt.Retargets, failed, replacement, replacementZone) {
		return nil
	}
	return ErrConflict
}

func hasGeometryRetarget(history []geometryRetarget, failed, replacement foundation.NodeID, replacementZone string) bool {
	return slices.ContainsFunc(history, func(move geometryRetarget) bool {
		return move.Failed == failed && move.Replacement == replacement && move.Zone == replacementZone
	})
}

func geometryTargetLayout(live mesh.Topology, change geometryTransition) (geometryLayout, error) {
	layout, err := makeGeometryLayout(live, change.Request)
	if err != nil || len(change.Retargets) == 0 {
		return layout, err
	}
	layout.next.Assignments = slices.Clone(layout.next.Assignments)
	for _, move := range change.Retargets {
		if err := layout.applyRetarget(live, move); err != nil {
			return geometryLayout{}, err
		}
	}
	return layout, nil
}

func (l *geometryLayout) applyRetarget(live mesh.Topology, move geometryRetarget) error {
	index := slices.IndexFunc(l.targets, func(a mesh.Assignment) bool { return a.Cell == move.Cell })
	if index < 0 || l.targets[index].Node != move.Failed || !validName(string(move.Replacement)) {
		return ErrConflict
	}
	if slices.ContainsFunc(l.next.Assignments, func(a mesh.Assignment) bool { return a.Node == move.Replacement }) ||
		slices.ContainsFunc(live.Assignments, func(a mesh.Assignment) bool {
			return a.Node == move.Replacement && a.Cell != move.Cell
		}) {
		return ErrConflict
	}
	for _, previous := range l.previous {
		if slices.Contains(previous, move.Replacement) {
			// A repeated pair is the same operation. Prevent cycles so an
			// older retry cannot be mistaken for a new role assignment.
			return ErrConflict
		}
	}
	assignment := slices.IndexFunc(l.next.Assignments, func(a mesh.Assignment) bool { return a.Cell == move.Cell })
	if assignment < 0 {
		return ErrConflict
	}
	if l.previous == nil {
		l.previous = make(map[foundation.CellID][]foundation.NodeID)
	}
	l.previous[move.Cell] = append(l.previous[move.Cell], move.Failed)
	l.targets[index].Node, l.targets[index].Zone = move.Replacement, move.Zone
	l.next.Assignments[assignment].Node, l.next.Assignments[assignment].Zone = move.Replacement, move.Zone
	l.nodes = append(l.nodes, move.Replacement)
	slices.Sort(l.nodes)
	l.nodes = slices.Compact(l.nodes)
	return nil
}

func (s *Store) checkGeometryRetargetBudget(checks []authoritykv.Check, change geometryTransition, layout geometryLayout,
	member mesh.Member,
) error {
	estimated := change
	if change.Phase == geometryDrain {
		// No target roster is pinned during drain. Include at least the new
		// member in the estimate before proceeding to the normal preflight.
		estimated.Targets = []mesh.Member{member}
	}
	estimated.Phase = geometryPreflight
	estimated.Scope, estimated.Cursor = len(layout.nodes), s.longestGeometryCursor(estimated, layout)
	estimated.Written, estimated.Complete, estimated.Processed = true, true, math.MaxUint64
	progress, err := s.geometryWrite(estimated)
	if err != nil {
		return err
	}
	if err := topologyBudget(checks, []authoritykv.Write{progress}); err != nil {
		return err
	}
	layout.next.ChangedAt = change.StartedAt
	publication, err := s.geometryPublication(change, layout.next)
	if err != nil {
		return err
	}
	finalChecks := append(slices.Clone(checks[:2]), authoritykv.Check{Key: s.topologyReceiptKey(change.Request.ID)})
	for _, target := range layout.targets {
		finalChecks = append(finalChecks, authoritykv.Check{Key: s.memberKey(target.Node)})
	}
	if change.Scoped {
		finalChecks = append(finalChecks, authoritykv.Check{Key: s.workSchemaKey()})
	}
	return topologyBudget(finalChecks, publication)
}

func topologyAssignmentsDigest(assignments []mesh.Assignment) (string, error) {
	normalized := mesh.Topology{Assignments: assignments}
	canonicalTopology(&normalized)
	for i := range normalized.Assignments {
		bounds := &normalized.Assignments[i].Bounds
		bounds.Min = normalizeTopologyZero(bounds.Min)
		bounds.Max = normalizeTopologyZero(bounds.Max)
	}
	raw, err := json.Marshal(normalized.Assignments)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

func normalizeTopologyZero(value foundation.Vec2) foundation.Vec2 {
	if value.X == 0 {
		value.X = 0
	}
	if value.Y == 0 {
		value.Y = 0
	}
	return value
}
