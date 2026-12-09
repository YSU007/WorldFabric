package world

import (
	"context"
	"errors"
	"fmt"
	"math"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/internal/runtimeevents"
)

var (
	ErrStaleAuthority  = errors.New("stale local authority")
	ErrOwnershipPolicy = errors.New("ownership policy rejected the requested placement")
)

// OwnershipOperation identifies why a Space is resolving an owner.
type OwnershipOperation uint8

const (
	OwnershipSpawn OwnershipOperation = iota
	OwnershipMove
	OwnershipTopology
	OwnershipTransfer
)

// OwnershipRequest describes the proposed spatial placement and, on explicit
// transfer, the requested owner. Current is zero when spawning. Layout is
// immutable and describes the Cells available after the operation.
type OwnershipRequest struct {
	Operation     OwnershipOperation
	Entity        foundation.EntityID
	Current       Authority
	Position      foundation.Vec2
	SpatialCell   foundation.CellID
	RequestedCell foundation.CellID
	Layout        *partition.Fixed
}

// OwnershipPolicy selects the Cell allowed to authoritatively write an
// entity. The choice is independent of the Cell's spatial bounds. Calls execute
// under the Space mutation lock. Policies must be deterministic and must not
// call back into Space. A policy shared by Spaces must support concurrent calls.
// OwnershipMove applies when the requested position differs from the current one.
type OwnershipPolicy interface {
	ChooseOwner(OwnershipRequest) (foundation.CellID, error)
}

// OwnershipPolicyFunc adapts a selector function to OwnershipPolicy.
type OwnershipPolicyFunc func(OwnershipRequest) (foundation.CellID, error)

func (f OwnershipPolicyFunc) ChooseOwner(req OwnershipRequest) (foundation.CellID, error) {
	return f(req)
}

// StickyOwnership keeps authority with the current Cell while it exists.
// Spawn and removal of the current Cell use the spatial placement. An explicit
// transfer may choose any Cell in the active layout.
type StickyOwnership struct{}

func (StickyOwnership) ChooseOwner(req OwnershipRequest) (foundation.CellID, error) {
	if req.Operation == OwnershipTransfer {
		return req.RequestedCell, nil
	}
	if req.Current.Cell != "" {
		if _, present := req.Layout.BoundsOf(req.Current.Cell); present {
			return req.Current.Cell, nil
		}
	}
	return req.SpatialCell, nil
}

func (s *Space) chooseAuthority(req OwnershipRequest) (Authority, error) {
	owner := req.SpatialCell
	if policy := s.config.OwnershipPolicy; policy != nil {
		selected, err := policy.ChooseOwner(req)
		if err != nil {
			return Authority{}, errors.Join(ErrOwnershipPolicy, err)
		}
		if _, found := req.Layout.BoundsOf(selected); !found {
			return Authority{}, fmt.Errorf("%w: %w: %q", ErrOwnershipPolicy, ErrCell, selected)
		}
		owner = selected
	}
	if req.Operation == OwnershipTransfer && owner != req.RequestedCell {
		return Authority{}, ErrOwnershipPolicy
	}
	if owner == req.Current.Cell {
		return req.Current, nil
	}
	if req.Current.Epoch == math.MaxUint64 {
		return Authority{}, ErrExhausted
	}
	return Authority{Cell: owner, Epoch: req.Current.Epoch + 1}, nil
}

// SpatialCell reports the Cell indexing the entity's current position.
func (s *Space) SpatialCell(id foundation.EntityID) (foundation.CellID, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if p := s.entities[id]; p != nil {
		return p.spatialCell.id, true
	}
	return "", false
}

// ApplyAtAuthority checks an observed Cell and Epoch in the same critical
// section that applies the command. Apply is the unfenced trusted local entry.
func (s *Space) ApplyAtAuthority(ctx context.Context, expected Authority, command entity.Command) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	p := s.entities[command.Target]
	if p == nil {
		return entity.ErrNotFound
	}
	if p.authority() != expected {
		if s.lifecycle != nil {
			s.publishLifecycleLocked(runtimeevents.Event{
				Type: runtimeevents.AuthorityRejected, Entity: command.Target, Cell: p.spatialCell.id,
				AuthorityCell: p.owner, Epoch: p.epoch, OldEpoch: expected.Epoch, SourceCell: expected.Cell,
				Version: p.record.Version(), Reason: "authority_fenced",
			})
		}
		return ErrStaleAuthority
	}
	return s.applyLocked(command)
}

// TransferAuthority compares the current owner and Epoch and asks the policy
// to authorize a target Cell. A successful change increments the epoch and
// refreshes Ghosts without altering spatial placement, entity state or timers.
func (s *Space) TransferAuthority(ctx context.Context, id foundation.EntityID, expected Authority,
	target foundation.CellID,
) (Authority, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Authority{}, err
	}
	p := s.entities[id]
	if p == nil {
		return Authority{}, entity.ErrNotFound
	}
	if p.authority() != expected {
		return Authority{}, ErrStaleAuthority
	}
	if s.cells[target] == nil {
		return Authority{}, ErrCell
	}
	if target == expected.Cell {
		return expected, nil
	}
	next, err := s.chooseAuthority(OwnershipRequest{
		Operation: OwnershipTransfer, Entity: id, Current: expected, Position: p.record.Position(),
		SpatialCell: p.spatialCell.id, RequestedCell: target, Layout: s.topology.layout,
	})
	if err != nil {
		return Authority{}, err
	}
	s.updateAuthorityPopulation(expected.Cell, next.Cell)
	p.owner, p.epoch = next.Cell, next.Epoch
	s.refreshHauntsLocked(id, p, expected)
	if s.lifecycle != nil {
		s.publishEntityLifecycleLocked(runtimeevents.LocalAuthorityChanged, id, p, expected.Cell, expected.Epoch)
	}
	return next, nil
}
