package meshnode

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func (n *Node) planHandlers(mux *http.ServeMux) {
	mux.HandleFunc("POST /v3/plan", func(w http.ResponseWriter, r *http.Request) {
		var plan simulation.Plan
		if readRequest(w, r, n.config.ClientToken, &plan) {
			writeResult(w, mesh.Empty{}, n.SubmitPlan(r.Context(), plan))
		}
	})
	mux.HandleFunc("POST /internal/v3/plan", func(w http.ResponseWriter, r *http.Request) {
		var request mesh.RoutedPlan
		if readRequest(w, r, n.config.Secret, &request) {
			writeResult(w, mesh.Empty{}, n.planLocal(r.Context(), request))
		}
	})
}

func (n *Node) SubmitPlan(ctx context.Context, plan simulation.Plan) error {
	if n.store == nil {
		return ErrPersistentMode
	}
	plan, key, err := n.canonicalPlan(plan)
	if err != nil {
		return err
	}
	current, err := n.store.Get(ctx, plan.Command.Target)
	if err != nil {
		return err
	}
	replayed, err := n.store.LookupReceipt(ctx, current.Authority.Entity, *key)
	if err != nil || replayed {
		return err
	}
	if current.Deleted {
		return entity.ErrNotFound
	}
	request := mesh.RoutedPlan{Authority: current.Authority, Fencing: current.Fencing, Plan: plan}
	if n.owns(current) {
		return n.planLocal(ctx, request)
	}
	n.load.noteCross(current.Authority.Cell)
	if err := mesh.Call(ctx, n.http, current.Authority.Endpoint, "/internal/v3/plan", n.config.Secret, request, nil); err != nil {
		return peerCommandError(err)
	}
	return nil
}

func (n *Node) canonicalPlan(plan simulation.Plan) (simulation.Plan, *authority.CommandKey, error) {
	if err := plan.Validate(); err != nil {
		return simulation.Plan{}, nil, entity.ErrInvalid
	}
	if plan.Command.Moves() && !n.config.Bounds.Owns(plan.Command.Vector) {
		return simulation.Plan{}, nil, world.ErrOutOfWorld
	}
	plan.Timers = slices.Clone(plan.Timers)
	for i := range plan.Timers {
		timer := &plan.Timers[i]
		if timer.Command.Moves() && !n.config.Bounds.Owns(timer.Command.Vector) {
			return simulation.Plan{}, nil, world.ErrOutOfWorld
		}
		timer.At = timer.At.UTC()
	}
	if len(plan.Timers) == 0 {
		plan.Timers = nil
	}
	key, err := operationKey("plan:", plan.ID, plan)
	return plan, key, err
}

func (n *Node) planLocal(ctx context.Context, request mesh.RoutedPlan) error {
	if n.store == nil {
		return ErrPersistentMode
	}
	if !n.routedAuthority(request.Authority, request.Fencing) || request.Authority.Entity != request.Plan.Command.Target {
		return ErrStaleAuthority
	}
	plan, key, err := n.canonicalPlan(request.Plan)
	if err != nil {
		return err
	}
	unlock := n.lockAuthorityWrite(request.Plan.Command.Target, !plan.Command.Moves())
	defer unlock()
	for range 3 {
		current, err := n.store.Get(ctx, plan.Command.Target)
		if err != nil {
			return err
		}
		replayed, err := n.store.LookupReceipt(ctx, current.Authority.Entity, *key)
		if err != nil || replayed {
			return err
		}
		if !n.owns(current) || current.Authority.Epoch != request.Authority.Epoch || current.Fencing != request.Fencing {
			return ErrStaleAuthority
		}
		if current.Deleted {
			return entity.ErrNotFound
		}
		err = n.commitPlan(ctx, current, plan, key)
		if !errors.Is(err, authority.ErrConflict) || errors.Is(err, authority.ErrOperationConflict) {
			return err
		}
		// Migration forwarding can advance the KV revision without changing
		// the entity state. Re-read and recheck the original precondition.
	}
	return authority.ErrConflict
}

func (n *Node) commitPlan(ctx context.Context, current authority.Record, plan simulation.Plan, key *authority.CommandKey) error {
	if len(plan.Timers) > 0 && !plan.Timers[0].At.After(time.Now()) {
		return entity.ErrInvalid
	}
	timers := make([]authority.Timer, 0, len(current.Timers)+len(plan.Timers))
	for _, timer := range current.Timers {
		if timer.Group != plan.Group {
			timers = append(timers, timer)
		}
	}
	if len(timers)+len(plan.Timers) > n.config.EventLimit {
		return ErrTimerCapacity
	}
	for i, timer := range plan.Timers {
		timers = append(timers, authority.Timer{
			ID: key.Digest + "-" + strconv.Itoa(i), Group: plan.Group, At: timer.At, Command: timer.Command,
		})
	}
	next, err := n.applyDurable(ctx, current, plan.Command, timers, key)
	if err != nil {
		return err
	}
	return n.install(next)
}
