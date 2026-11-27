package meshnode

import (
	"context"
	"errors"
	"slices"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type guardMotionAck struct {
	input *guardInput
	owner mesh.Authority
}

func (n *Node) submitGuardedMotion(ctx context.Context, command entity.Command, key authority.CommandKey,
	condition entity.PublicUintCondition,
) (mesh.Authority, error) {
	if n.guardedMotion == nil {
		return n.commandVelocityLocal(ctx, command, key, nil, &condition)
	}
	if command.Kind != entity.SetVelocity || command.Validate() != nil || condition.Validate() != nil {
		return mesh.Authority{}, entity.ErrInvalid
	}
	input, err := n.guardedMotion.enqueue(ctx, authority.GuardedMotionCommand{Command: command, Key: key, Condition: condition})
	if err != nil {
		return mesh.Authority{}, err
	}
	wait := 2 * min(n.config.TickInterval, 50*time.Millisecond)
	// A stop cannot join motion. It waits for any earlier operation on the
	// same entity, then goes straight to the existing scalar path.
	if command.Vector == (foundation.Vec2{}) {
		wait = 0
	}
	reply := n.guardedMotion.wait(input, wait, func(ctx context.Context, queued authority.GuardedMotionCommand) (mesh.Authority, error) {
		return n.commandVelocityLocal(ctx, queued.Command, queued.Key, nil, &queued.Condition)
	})
	return reply.owner, reply.err
}

func (n *Node) flushGuardedMotion(ctx context.Context, writer *authority.MotionWriter, records, pending []authority.Record,
	indices []int, now time.Time, heads []*guardInput, jobs *[]int, acks *[]guardMotionAck,
) (bool, error) {
	room := min(authority.MaxMotionBatch-len(pending), authority.MaxGuardedMotionCommands)
	if len(heads) == 0 || room <= 0 {
		return n.flushMotion(ctx, writer, records, pending, indices, now, jobs)
	}
	var operations [authority.MaxGuardedMotionCommands]authority.GuardedMotionCommand
	var selected [authority.MaxGuardedMotionCommands]*guardInput
	var resultIndices [authority.MaxGuardedMotionCommands]int
	count := 0
	for _, head := range heads {
		if count == room {
			break
		}
		index := slices.IndexFunc(pending, func(row authority.Record) bool {
			return row.Authority.Entity == head.op.Command.Target
		})
		if index < 0 || !writer.HasFusedGuardedProof(head.op) || !n.guardedMotion.claimTick(head) {
			continue
		}
		operations[count], selected[count], resultIndices[count] = head.op, head, index
		count++
	}
	if count == 0 {
		return n.flushMotion(ctx, writer, records, pending, indices, now, jobs)
	}
	updated, err := writer.CommitGuardedFromFused(ctx, pending, operations[:count], now, n.config.TickInterval)
	if err == nil && len(updated) != len(pending) {
		err = authoritykv.ErrResultUnknown
	}
	if err == nil {
		n.load.motionBatches.acknowledged.Add(1)
		n.load.motionBatches.rows.Add(uint64(len(updated)))
		for i, next := range updated {
			records[indices[i]] = next
		}
		for i, input := range selected[:count] {
			*acks = append(*acks, guardMotionAck{input: input, owner: updated[resultIndices[i]].Authority})
		}
		return false, nil
	}
	if errors.Is(err, authoritykv.ErrResultUnknown) {
		n.load.motionBatches.unknown.Add(1)
		for _, input := range selected[:count] {
			n.guardedMotion.finishTick(input, guardInputReply{err: err})
		}
		return false, err
	}
	for _, input := range selected[:count] {
		n.guardedMotion.allowScalar(input)
	}
	return n.flushMotion(ctx, writer, records, pending, indices, now, jobs)
}

func (n *Node) finishGuardedMotion(acks []guardMotionAck, publishErr error) {
	for _, ack := range acks {
		reply := guardInputReply{owner: ack.owner}
		if publishErr != nil {
			reply.err = errors.Join(authoritykv.ErrResultUnknown, publishErr)
		}
		n.guardedMotion.finishTick(ack.input, reply)
	}
}
