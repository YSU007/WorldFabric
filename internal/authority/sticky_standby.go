package authority

import (
	"cmp"
	"encoding/json"
	"slices"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

const (
	stickyStandbyMode                                  = "sticky-standby-v1"
	stickyGeometryStandbyMode                          = "sticky-geometry-standby-v1"
	stickyResizeStandbyMode                            = "sticky-resize-standby-v1"
	stickyBalanceStandbyMode                           = "sticky-balance-standby-v1"
	stickyMotionPageStandbyMode                        = "sticky-motion-page-standby-v1"
	stickyMotionPageGuardWireV2StandbyMode             = "sticky-motion-page-guards-wire-v2-standby-v1"
	stickyMotionPageGuardWideStandbyMode               = "sticky-motion-page-guards-wire-v2-512-standby-v1"
	stickyMotionPageGuardWideRosterStandbyMode         = "sticky-motion-page-guards-wire-v2-512-roster-standby-v1"
	stickyMotionPageGuardWideCompactReceiptStandbyMode = "sticky-motion-page-guards-wire-v2-512-roster-velocity-receipts-standby-v1"
	stickyMotionPageGuardWideLosslessStandbyMode       = "sticky-motion-page-guards-wire-v3-512-roster-velocity-receipts-standby-v1"
	stickyMotionPageGuardWideRelativeStandbyMode       = "guarded-relative-standby-v1"
)

func (s *Store) hasStickyGeometryStandby() bool {
	return s.stickyGeometry && s.stickyStandby != nil
}

func (s *Store) hasStickyMotionPageStandby() bool {
	return s.stickyMotionPage && s.stickyStandby != nil
}

// stickyStandbyPolicy is the immutable namespace descriptor. Routing
// publications may select another member of a Cell's configured cohort.
type stickyStandbyPolicy struct {
	Mode           string              `json:"mode"`
	Bounds         foundation.Bounds   `json:"bounds"`
	Primaries      []mesh.Assignment   `json:"primaries"`
	MotionBarriers []foundation.Bounds `json:"motion_barriers,omitempty"`
	Standbys       []mesh.Standby      `json:"standbys"`
}

func makeStickyStandbyPolicy(base mesh.Topology, standbys []mesh.Standby) (*stickyStandbyPolicy, error) {
	cells := make(map[foundation.CellID]bool, len(base.Assignments))
	nodes := make(map[foundation.NodeID]bool, len(base.Assignments)+len(standbys))
	for _, primary := range base.Assignments {
		cells[primary.Cell], nodes[primary.Node] = true, true
	}
	for _, standby := range standbys {
		if !validName(string(standby.Node)) || !cells[standby.Cell] || nodes[standby.Node] ||
			(standby.Zone != "" && !validName(standby.Zone)) {
			return nil, ErrConflict
		}
		nodes[standby.Node] = true
	}
	ordered := slices.Clone(standbys)
	slices.SortFunc(ordered, func(a, b mesh.Standby) int { return cmp.Compare(a.Node, b.Node) })
	return &stickyStandbyPolicy{Mode: stickyStandbyMode, Bounds: base.Bounds, Primaries: base.Assignments,
		MotionBarriers: base.MotionBarriers, Standbys: ordered}, nil
}

func (p *stickyStandbyPolicy) descriptor() ([]byte, error) {
	return json.Marshal(p)
}

func (p *stickyStandbyPolicy) authorizes(t mesh.Topology) bool {
	resize := p.Mode == stickyResizeStandbyMode || p.Mode == stickyBalanceStandbyMode
	mutable := resize || p.Mode == stickyGeometryStandbyMode
	if !t.StickyOwnership || t.Bounds != p.Bounds || (!mutable && t.EffectiveGeometryVersion() != 1) ||
		!slices.Equal(t.MotionBarriers, p.MotionBarriers) {
		return false
	}
	if resize {
		return p.authorizesResizedCells(t.Assignments)
	}
	if len(t.Assignments) != len(p.Primaries) {
		return false
	}
	for i, current := range t.Assignments {
		primary := p.Primaries[i]
		if current.Cell != primary.Cell || (!mutable && current.Bounds != primary.Bounds) {
			return false
		}
		if !p.authorizesOwner(primary, current) {
			return false
		}
	}
	return true
}

func (p *stickyStandbyPolicy) authorizesOwner(primary, current mesh.Assignment) bool {
	return (current.Node == primary.Node && current.Zone == primary.Zone) ||
		slices.Contains(p.Standbys, mesh.Standby{Node: current.Node, Cell: current.Cell, Zone: current.Zone})
}

func (p *stickyStandbyPolicy) primaryCell(cell foundation.CellID) int {
	return slices.IndexFunc(p.Primaries, func(primary mesh.Assignment) bool { return primary.Cell == cell })
}

func (p *stickyStandbyPolicy) authorizesResizedCells(assignments []mesh.Assignment) bool {
	for _, current := range assignments {
		if i := p.primaryCell(current.Cell); i >= 0 {
			if !p.authorizesOwner(p.Primaries[i], current) {
				return false
			}
			continue
		}
		// New Cells have their own admission, outside the configured standby roster.
		if slices.ContainsFunc(p.Primaries, func(a mesh.Assignment) bool { return a.Node == current.Node }) ||
			slices.ContainsFunc(p.Standbys, func(a mesh.Standby) bool { return a.Node == current.Node }) {
			return false
		}
	}
	return true
}

func (s *Store) checkStandbyPolicy(live, proposed mesh.Topology) error {
	if !live.StickyOwnership {
		return nil
	}
	if s.stickyStandby == nil {
		return ErrStickyFixedLayout
	}
	if !s.stickyStandby.authorizes(live) || !s.stickyStandby.authorizes(proposed) {
		return ErrFenced
	}
	if s.stickyResize {
		for _, current := range live.Assignments {
			if s.stickyStandby.primaryCell(current.Cell) < 0 && !slices.Contains(proposed.Assignments, current) {
				return ErrFenced
			}
		}
	}
	return nil
}
