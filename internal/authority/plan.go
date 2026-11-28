package authority

import (
	"context"
	"errors"
	"strconv"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/protocol/mesh"
)

var (
	ErrTimerCapacity = errors.New("entity timer queue full")
	// ErrPlanRequiresRouting means the anchored path could not accept the
	// plan and has not written anything. The caller can route the original plan.
	ErrPlanRequiresRouting = errors.New("simulation plan requires ordinary routing")
)

// PlanTimers replaces the selected timer group, keeping canonical deadlines
// and IDs. The caller already validated the plan and canonical command key.
func PlanTimers(current []Timer, plan simulation.Plan, key CommandKey, limit int) ([]Timer, error) {
	timers := make([]Timer, 0, len(current)+len(plan.Timers))
	for _, timer := range current {
		if timer.Group != plan.Group {
			timers = append(timers, timer)
		}
	}
	if len(timers)+len(plan.Timers) > limit {
		return nil, ErrTimerCapacity
	}
	for i, timer := range plan.Timers {
		timers = append(timers, Timer{
			ID: key.Digest + "-" + strconv.Itoa(i), Group: plan.Group, At: timer.At, Command: timer.Command,
		})
	}
	return timers, nil
}

// CommitAnchoredPlan applies a normalized local plan in one coherent read and
// one fenced transaction. A plan that changes its initial position needs the
// normal routing path even when its current and desired cells are the same.
func (s *Store) CommitAnchoredPlan(ctx context.Context, actor mesh.Identity, cell foundation.CellID,
	key CommandKey, plan simulation.Plan, eventLimit int,
) (Record, bool, error) {
	if err := plan.Validate(); err != nil {
		return Record{}, false, entity.ErrInvalid
	}
	key, valid := canonicalKey(key)
	if !valid {
		return Record{}, false, ErrConflict
	}
	if !validIdentity(actor) {
		return Record{}, false, ErrPlanRequiresRouting
	}
	id := plan.Command.Target
	keys := []string{s.recordKey(id), s.receiptKey(id, key.ID), s.topologyKey(), s.memberKey(actor.Node)}
	for range 3 {
		if err := ctx.Err(); err != nil {
			return Record{}, false, err
		}
		reads := exactRead{kv: s.kv}
		if err := reads.load(ctx, keys...); err != nil {
			return Record{}, false, err
		}
		// Unlike the ordinary path, this attempt requires all four points in
		// one read. The exact reader can fall back to ordered point reads.
		if len(reads.values) != len(keys) {
			return Record{}, false, ErrPlanRequiresRouting
		}
		current, receipt, replayed, err := s.resolveCommandAt(ctx, &reads, id, key, nil)
		if err != nil {
			return current, false, err
		}
		topology, _, err := s.readActiveRecordPlacement(ctx, reads.get, current)
		if err != nil {
			return Record{}, false, err
		}
		if replayed {
			return current, true, nil
		}
		if current.Deleted {
			return Record{}, false, entity.ErrNotFound
		}
		if topology.revision == 0 || identity(current.Authority) != actor || current.Authority.Cell != cell ||
			(plan.Command.Moves() && plan.Command.Vector != current.State.Position) {
			return Record{}, false, ErrPlanRequiresRouting
		}
		for _, timer := range plan.Timers {
			if timer.Command.Moves() && !topology.Bounds.Owns(timer.Command.Vector) {
				return Record{}, false, ErrPlanRequiresRouting
			}
		}
		memberCheck, err := s.ownerCheck(ctx, reads.get, actor, current, current)
		if errors.Is(err, ErrFenced) {
			return Record{}, false, ErrPlanRequiresRouting
		}
		if err != nil {
			return Record{}, false, err
		}
		timers, err := PlanTimers(current.Timers, plan, key, eventLimit)
		if err != nil {
			return Record{}, false, err
		}
		state, err := entity.Restore(current.State)
		if err != nil {
			return Record{}, false, err
		}
		if err := state.Apply(plan.Command); err != nil {
			return Record{}, false, err
		}
		update := Update{State: state.Snapshot(), Timers: timers, Key: &key, Effect: &plan.Command}
		if err := validateResolvedUpdate(current, update); err != nil {
			return Record{}, false, err
		}
		next, committed, err := s.commitResolvedAtTopology(ctx, current, memberCheck, update, receipt, topology)
		if err != nil || committed {
			return next, false, err
		}
	}
	return Record{}, false, ErrConflict
}
