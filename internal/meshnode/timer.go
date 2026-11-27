package meshnode

import (
	"context"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func (n *Node) Timer(ctx context.Context, request mesh.TimerRequest) error {
	if n.store == nil {
		return ErrPersistentMode
	}
	if err := n.validateTimer(request); err != nil {
		return err
	}
	request.At = request.At.UTC()
	key, err := operationKey("schedule:", request.ID, request)
	if err != nil {
		return err
	}
	current, err := n.store.Get(ctx, request.Command.Target)
	if err != nil {
		return err
	}
	replayed, err := n.store.LookupReceipt(ctx, current.Authority.Entity, *key)
	if err != nil || replayed {
		return err
	}
	if n.owns(current) {
		return n.timerLocal(ctx, current, request)
	}
	routed := mesh.RoutedTimer{Authority: current.Authority, Fencing: current.Fencing, Request: request}
	if err := mesh.Call(ctx, n.http, current.Authority.Endpoint, "/internal/v2/timer", n.config.Secret, routed, nil); err != nil {
		return peerCommandError(err)
	}
	return nil
}

func (n *Node) validateTimer(request mesh.TimerRequest) error {
	if err := request.Command.Validate(); err != nil {
		return err
	}
	if request.At.IsZero() {
		return entity.ErrInvalid
	}
	if request.Command.Moves() && !n.config.Bounds.Owns(request.Command.Vector) {
		return world.ErrOutOfWorld
	}
	return nil
}

func (n *Node) timerLocal(ctx context.Context, expected authority.Record, request mesh.TimerRequest) error {
	if err := n.validateTimer(request); err != nil {
		return err
	}
	request.At = request.At.UTC()
	key, err := operationKey("schedule:", request.ID, request)
	if err != nil {
		return err
	}
	unlock := n.lockAuthorityWrite(request.Command.Target, true)
	defer unlock()
	current, err := n.store.Get(ctx, request.Command.Target)
	if err != nil {
		return err
	}
	replayed, err := n.store.LookupReceipt(ctx, current.Authority.Entity, *key)
	if err != nil || replayed {
		return err
	}
	if !n.owns(current) || current.Authority.Epoch != expected.Authority.Epoch || current.Fencing != expected.Fencing ||
		current.Authority.Entity != expected.Authority.Entity || current.Deleted {
		return ErrStaleAuthority
	}
	if !request.At.After(time.Now()) {
		return entity.ErrInvalid
	}
	if len(current.Timers) >= n.config.EventLimit {
		return ErrTimerCapacity
	}
	timers := append(current.Timers, authority.Timer{ID: request.ID, At: request.At, Command: request.Command})
	next, err := n.store.Commit(ctx, n.identity(), current, authority.Update{
		State: current.State, Timers: timers, Key: key,
	})
	if err != nil {
		return err
	}
	return n.install(next)
}
