package meshnode

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

var (
	ErrPersistentMode = errors.New("operation requires durable mesh authority")
	ErrTimerCapacity  = errors.New("entity timer queue full")
)

func operationKey(prefix, id string, value any) (*authority.CommandKey, error) {
	if len(id) == 0 || len(id) > 96 || !utf8.ValidString(id) || strings.TrimSpace(id) != id {
		return nil, entity.ErrInvalid
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256(encoded)
	return &authority.CommandKey{ID: prefix + id, Digest: hex.EncodeToString(hash[:])}, nil
}

func (n *Node) Command(ctx context.Context, request mesh.CommandRequest) (mesh.Authority, error) {
	if n.store == nil {
		return mesh.Authority{}, ErrPersistentMode
	}
	if err := request.Command.Validate(); err != nil {
		return mesh.Authority{}, err
	}
	key, err := operationKey("command:", request.ID, request.Command)
	if err != nil {
		return mesh.Authority{}, err
	}
	current, err := n.store.Get(ctx, request.Command.Target)
	if err != nil {
		return mesh.Authority{}, err
	}
	replayed, err := n.store.LookupReceipt(ctx, current.Authority.Entity, *key)
	if err != nil {
		return mesh.Authority{}, err
	}
	if replayed {
		return n.readAuthority(ctx, request.Command.Target)
	}
	if current.Deleted {
		return mesh.Authority{}, entity.ErrNotFound
	}
	if n.owns(current) {
		return n.commandLocal(ctx, current, request)
	}
	routed := mesh.RoutedCommandV2{Authority: current.Authority, Fencing: current.Fencing, Request: request}
	var result mesh.Authority
	n.load.noteCross(current.Authority.Cell)
	if err := mesh.Call(ctx, n.http, current.Authority.Endpoint, "/internal/v2/command", n.config.Secret, routed, &result); err != nil {
		return mesh.Authority{}, peerCommandError(err)
	}
	return result, nil
}

func (n *Node) readAuthority(ctx context.Context, id foundation.EntityID) (mesh.Authority, error) {
	current, err := n.store.Get(ctx, id)
	return current.Authority, err
}

func (n *Node) commandLocal(ctx context.Context, expected authority.Record, request mesh.CommandRequest) (mesh.Authority, error) {
	key, err := operationKey("command:", request.ID, request.Command)
	if err != nil {
		return mesh.Authority{}, err
	}
	if err := request.Command.Validate(); err != nil {
		return mesh.Authority{}, err
	}
	n.writes.Lock()
	defer n.writes.Unlock()
	for range 3 {
		current, err := n.store.Get(ctx, request.Command.Target)
		if err != nil {
			return mesh.Authority{}, err
		}
		replayed, err := n.store.LookupReceipt(ctx, current.Authority.Entity, *key)
		if err != nil {
			return mesh.Authority{}, err
		}
		if replayed {
			return n.readAuthority(ctx, request.Command.Target)
		}
		if !n.owns(current) || current.Authority.Epoch != expected.Authority.Epoch || current.Fencing != expected.Fencing ||
			current.Authority.Entity != expected.Authority.Entity || current.Deleted {
			return mesh.Authority{}, ErrStaleAuthority
		}
		next, err := n.applyDurable(ctx, current, request.Command, current.Timers, key)
		if errors.Is(err, authority.ErrConflict) && !errors.Is(err, authority.ErrOperationConflict) {
			continue
		}
		if err != nil {
			return mesh.Authority{}, err
		}
		return next.Authority, n.install(next)
	}
	return mesh.Authority{}, authority.ErrConflict
}

func (n *Node) applyDurable(ctx context.Context, current authority.Record, command entity.Command,
	timers []authority.Timer, key *authority.CommandKey,
) (authority.Record, error) {
	record, err := entity.Restore(current.State)
	if err != nil {
		return authority.Record{}, err
	}
	if err := record.CheckVersion(command); err != nil {
		return authority.Record{}, err
	}
	change := authority.Update{State: current.State, Timers: timers, Key: key}
	if key != nil {
		change.Effect = &command
	}
	if command.Kind == entity.Despawn {
		change.Deleted, change.Timers = true, nil
		return n.store.Commit(ctx, n.identity(), current, change)
	}
	if err := record.Apply(command); err != nil {
		return authority.Record{}, err
	}
	change.State = record.Snapshot()
	if command.Moves() {
		top, err := n.currentTopology(ctx)
		if err != nil {
			return authority.Record{}, err
		}
		cell, found := top.partition.Locate(command.Vector)
		if !found {
			return authority.Record{}, world.ErrOutOfWorld
		}
		if cell != current.Authority.Cell {
			start := time.Now()
			result, err := n.moveAuthority(ctx, top, current, cell, change)
			n.load.handoffs.Add(1)
			n.load.handoffNanos.Add(int64(time.Since(start)))
			if err != nil {
				n.load.handoffFailures.Add(1)
			}
			return result, err
		}
	}
	return n.store.Commit(ctx, n.identity(), current, change)
}

func (n *Node) durableTick(ctx context.Context) error {
	var records []authority.Record
	var work authority.WorkSnapshot
	var err error
	integrate := n.config.SimulationMode != simulation.EventDriven
	if n.workIndex != nil {
		work, err = n.workIndex.List(ctx, n.member.Node, integrate)
		records = work.Records
	} else if integrate {
		records, err = n.store.ListTick(ctx)
	} else {
		records, err = n.store.List(ctx)
	}
	if err != nil {
		return err
	}
	now := time.Now()
	var failures error
	var writer *authority.MotionWriter
	var motionPrepared bool
	var pending [authority.MaxMotionBatch]authority.Record
	var indices [authority.MaxMotionBatch]int
	size := 0
	flush := func() {
		if size != 0 {
			err := n.flushMotion(ctx, writer, records, pending[:size], indices[:size], now)
			if err != nil {
				failures = errors.Join(failures, err)
			}
			size = 0
		}
	}
	for i, record := range records {
		if err := ctx.Err(); err != nil {
			return errors.Join(failures, err)
		}
		if record.Deleted {
			continue
		}
		if record.Authority.Node != n.member.Node {
			// The durable ready record lets the target complete a handoff
			// even if the source disappears before sending Commit.
			if m := record.Migration; m != nil && m.Target == n.identity() &&
				(m.Stage == authority.TargetReady || m.Stage == authority.Committing || m.Stage == authority.Recovering) {
				flush()
				if next, err := n.driveMigration(ctx, record); err == nil {
					records[i] = next
				} else {
					failures = errors.Join(failures, err)
				}
			}
			continue
		}
		if integrate && n.owns(record) && record.BeforeMotion(now) {
			if !motionPrepared {
				motionPrepared = true
				writer, err = n.store.PrepareMotion(ctx, n.identity())
				if err != nil {
					failures = errors.Join(failures, err)
				}
			}
			if writer == nil {
				continue
			}
			if writer.Accepts(record, now, n.config.TickInterval) {
				pending[size], indices[size] = record, i
				size++
				if size == len(pending) {
					flush()
				}
				continue
			}
		}
		// Keep timers, handoffs and recovery in the existing order. Empty
		// idle records need no flush between two independent movers.
		if !n.owns(record) || len(record.Timers) != 0 || (integrate && record.State.Velocity != (foundation.Vec2{})) ||
			(record.Migration != nil && unfinished(record.Migration.Stage)) {
			flush()
		}
		if !n.owns(record) {
			record, err = n.store.Recover(ctx, n.identity(), record.Authority.Entity)
			if err != nil {
				failures = errors.Join(failures, err)
				continue
			}
		}
		if m := record.Migration; m != nil && unfinished(m.Stage) {
			record, err = n.driveMigration(ctx, record)
		} else {
			record, err = n.tickEntity(ctx, record, now)
		}
		if err != nil {
			failures = errors.Join(failures, err)
			continue
		}
		records[i] = record
	}
	flush()
	n.collectCosts(records)
	if n.workIndex != nil {
		return errors.Join(failures, n.installWork(work))
	}
	return errors.Join(failures, n.install(records...))
}

func (n *Node) flushMotion(ctx context.Context, writer *authority.MotionWriter, records, pending []authority.Record,
	indices []int, now time.Time,
) error {
	updated, err := writer.Commit(ctx, pending, now, n.config.TickInterval)
	if err == nil {
		for i, next := range updated {
			records[indices[i]] = next
		}
		return nil
	}
	// These failures establish that the transaction applied none of its
	// writes. Isolate the offending row so unrelated movers can progress.
	if errors.Is(err, authoritykv.ErrResultUnknown) || (!errors.Is(err, authority.ErrConflict) &&
		!errors.Is(err, authority.ErrMotionLimit) && !errors.Is(err, authority.ErrMotionRecord) && !errors.Is(err, entity.ErrExhausted)) {
		return err
	}
	if len(pending) > 1 {
		middle := len(pending) / 2
		left := n.flushMotion(ctx, writer, records, pending[:middle], indices[:middle], now)
		right := n.flushMotion(ctx, writer, records, pending[middle:], indices[middle:], now)
		return errors.Join(left, right)
	}
	if !errors.Is(err, authority.ErrMotionLimit) {
		return err
	}
	// The original single-record path can accept a payload larger than
	// the batch's conservative byte budget.
	next, err := n.tickEntity(ctx, pending[0], now)
	if err == nil {
		records[indices[0]] = next
	}
	return err
}

func (n *Node) tickEntity(ctx context.Context, current authority.Record, now time.Time) (authority.Record, error) {
	// Before applying motion, consume due timers one by one using the same
	// authoritative commit and receipt transaction as external commands.
	for len(current.Timers) > 0 && n.owns(current) && !current.Deleted {
		due := 0
		for i, timer := range current.Timers {
			best := current.Timers[due]
			if timer.At.Before(best.At) || (timer.At.Equal(best.At) &&
				(timer.Group < best.Group || (timer.Group == best.Group && timer.ID < best.ID))) {
				due = i
			}
		}
		timer := current.Timers[due]
		if timer.At.After(now) {
			break
		}
		var key *authority.CommandKey
		var err error
		if timer.Group == "" {
			key, err = operationKey("fire:", timer.ID, timer.Command)
		} else {
			key, err = operationKey("fire-plan:"+timer.Group+":", timer.ID, timer.Command)
		}
		if err != nil {
			return current, err
		}
		remaining := make([]authority.Timer, 0, len(current.Timers)-1)
		remaining = append(remaining, current.Timers[:due]...)
		remaining = append(remaining, current.Timers[due+1:]...)
		next, err := n.applyDurable(ctx, current, timer.Command, remaining, key)
		if errors.Is(err, entity.ErrVersionConflict) {
			// This application precondition has expired. Observe the failed
			// timer once and let later events proceed in deadline order.
			next, err = n.store.Commit(ctx, n.identity(), current, authority.Update{
				State: current.State, Timers: remaining, Key: key, Outcome: authority.Skipped, Effect: &timer.Command,
			})
		}
		if err != nil {
			return current, err
		}
		current = next
	}
	s := current.State
	if !n.owns(current) || current.Deleted || n.config.SimulationMode == simulation.EventDriven || s.Velocity == (foundation.Vec2{}) {
		return current, nil
	}
	command := current.MotionCommand(n.config.Bounds, n.config.TickInterval)
	return n.applyDurable(ctx, current, command, current.Timers, nil)
}

func peerCommandError(err error) error {
	var status *mesh.HTTPError
	if errors.As(err, &status) && status.Status < http.StatusInternalServerError {
		return status
	}
	return fmt.Errorf("%w: %w", ErrPeerUnavailable, err)
}
