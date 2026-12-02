package meshnode

import (
	"context"
	"errors"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type fusedTickVelocity struct {
	motion []authority.Record
	warm   []tickVelocityCommit
	cold   []tickVelocityCommit
}

// A fused result consumes both cohorts together. A confirmed no-write returns
// handled=false and leaves the caller's slices and projection untouched.
func (n *Node) tryFuseTickColdVelocity(ctx context.Context, writer *authority.MotionWriter, inventory, moving []authority.Record,
	warm, cold []*tickVelocityRequest, now time.Time,
) (result fusedTickVelocity, handled bool, err error) {
	if len(cold) == 0 {
		return result, false, nil
	}
	q := n.tickVelocity
	q.fusedAttempted.Add(1)
	if len(warm)+len(cold) > maxTickVelocityLimit {
		q.fusedFallback.Add(1)
		return result, false, nil
	}
	var inputs [maxTickVelocityLimit]authority.MotionVelocityInput
	var indices [maxTickVelocityLimit]int
	for i, request := range warm {
		inputs[i] = request.motionInput()
	}
	for i, request := range cold {
		if request.ctx.Err() != nil {
			q.fusedFallback.Add(1)
			return result, false, nil
		}
		index, found := findTickVelocityCandidate(inventory, request.input.Command.Target)
		if !found {
			q.fusedFallback.Add(1)
			return result, false, nil
		}
		indices[i] = index
		inputs[len(warm)+i] = request.input
	}
	var remember func(foundation.EntityID, authority.MotionVelocityProof)
	if n.config.DurableMotionAckVelocity {
		remember = n.velocityProofs.remember
	}
	moved, started, committed, err := writer.TryCommitPageGuardedWithCold(ctx, moving, inputs[:len(warm)],
		inputs[len(warm):len(warm)+len(cold)], now, n.cadence().TickInterval, remember)
	if err == nil && !committed {
		q.fusedFallback.Add(1)
		return result, false, nil
	}
	if err == nil {
		result, err = attachFusedTickResults(moved, moving, inventory, started, warm, cold, indices[:len(cold)])
	}
	if err != nil {
		if errors.Is(err, authoritykv.ErrResultUnknown) {
			n.load.motionBatches.unknown.Add(1)
			q.fusedUnknown.Add(1)
		}
		for _, requests := range [][]*tickVelocityRequest{warm, cold} {
			for _, request := range requests {
				request.plan = nil
				q.complete(request, mesh.Authority{}, err)
			}
		}
		return fusedTickVelocity{}, true, err
	}
	for _, request := range warm {
		request.plan = nil
	}
	q.fusedCommitted.Add(1)
	n.load.motionBatches.guardAttempted.Add(1)
	n.load.motionBatches.guardApplied.Add(1)
	return result, true, nil
}

func attachFusedTickResults(moved, moving, inventory, started []authority.Record, warm, cold []*tickVelocityRequest,
	indices []int,
) (fusedTickVelocity, error) {
	if len(moved) != len(moving) || len(started) != len(cold) {
		return fusedTickVelocity{}, authoritykv.ErrResultUnknown
	}
	result := fusedTickVelocity{motion: moved, warm: make([]tickVelocityCommit, 0, len(warm)),
		cold: make([]tickVelocityCommit, 0, len(cold))}
	for _, request := range warm {
		i, found := findTickVelocityCandidate(moved, request.input.Command.Target)
		if !found {
			return fusedTickVelocity{}, authoritykv.ErrResultUnknown
		}
		result.warm = append(result.warm, tickVelocityCommit{request: request, owner: moved[i].Authority})
	}
	for i, request := range cold {
		row, index := started[i], indices[i]
		if row.Authority.Entity != request.input.Command.Target || row.Authority != inventory[index].Authority {
			return fusedTickVelocity{}, authoritykv.ErrResultUnknown
		}
		result.cold = append(result.cold, tickVelocityCommit{request: request, owner: row.Authority, recordIndex: index})
	}
	for i, index := range indices {
		inventory[index] = started[i]
	}
	return result, nil
}
