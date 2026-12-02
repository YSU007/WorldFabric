package meshnode

import (
	"cmp"
	"context"
	"errors"
	"slices"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// Each cohort starts from a fresh read or the existing exact Stop witness.
// Run them in sequence because disjoint pages still share this owner's roster stamp.
func (n *Node) commitColdTickVelocityCohorts(ctx context.Context, records []authority.Record,
	topologyRevision int64, claimed []*tickVelocityRequest, proof *authority.WorkTickTopology, writer *authority.MotionWriter,
) ([]tickVelocityCommit, []*tickVelocityRequest, error) {
	if !n.config.StickyMotionTickVelocityCohorts {
		return n.commitColdTickVelocities(ctx, records, topologyRevision, claimed, proof, writer)
	}
	page := func(request *tickVelocityRequest) uint64 {
		return authority.WideMotionPageGroup(request.input.Command.Target)
	}
	slices.SortStableFunc(claimed, func(a, b *tickVelocityRequest) int { return cmp.Compare(page(a), page(b)) })
	var commits []tickVelocityCommit
	var fallback []*tickVelocityRequest
	for len(claimed) != 0 {
		end := 0
		for groups := 1; end < len(claimed); groups++ {
			next := end + 1
			for next < len(claimed) && page(claimed[next]) == page(claimed[end]) {
				next++
			}
			if !authority.FitsWideColdVelocityCohort(next, groups) {
				break
			}
			end = next
		}
		// Admission bounds each physical page before reserving its requests.
		// An unexpected oversize must take the existing no-write path.
		if end == 0 {
			return commits, append(fallback, claimed...), nil
		}
		applied, released, err := n.commitColdTickVelocities(ctx, records, topologyRevision, claimed[:end], proof, writer)
		commits = append(commits, applied...)
		fallback = append(fallback, released...)
		claimed = claimed[end:]
		if err != nil {
			// The failed cohort is already replied to by the attempt; only
			// unattempted cohorts may use the scalar route.
			return commits, append(fallback, claimed...), err
		}
	}
	return commits, fallback, nil
}

func (n *Node) canStartColdVelocity(record authority.Record) bool {
	return n.owns(record) && !record.Deleted && record.State.Velocity == (foundation.Vec2{}) &&
		len(record.Timers) == 0 && record.Migration == nil
}

// Cold writes use a separate CAS after movement. The optional Stop witness
// skips the fresh snapshot only while its exact physical and roster compares hold.
func (n *Node) commitColdTickVelocities(ctx context.Context, records []authority.Record, topologyRevision int64, claimed []*tickVelocityRequest,
	proof *authority.WorkTickTopology, writer *authority.MotionWriter,
) (
	[]tickVelocityCommit, []*tickVelocityRequest, error,
) {
	q := n.tickVelocity
	var inputBuffer [maxTickVelocityLimit]authority.MotionVelocityInput
	var batchBuffer [maxTickVelocityLimit]*tickVelocityRequest
	var recordIndices [maxTickVelocityLimit]int
	inputs, batch := inputBuffer[:0], batchBuffer[:0]
	for _, request := range claimed {
		if err := request.ctx.Err(); err != nil {
			q.complete(request, mesh.Authority{}, err)
			continue
		}
		idx, found := findTickVelocityCandidate(records, request.input.Command.Target)
		if !found {
			// Normally each claim points to an entry in this same inventory.
			q.complete(request, mesh.Authority{}, authority.ErrNotFound)
			continue
		}
		recordIndices[len(batch)] = idx
		inputs = append(inputs, request.input)
		batch = append(batch, request)
	}
	if len(batch) == 0 {
		return nil, nil, nil
	}
	q.coldAttempts.Add(1)
	var updated []authority.Record
	var committed bool
	var err error
	actor, cell := n.identity(), n.member.Cell
	switch {
	case proof != nil && n.config.StickyMotionColdGuardRebase:
		updated, committed, err = proof.TryCommitColdVelocitiesWithGuardRebase(ctx, writer, actor, cell, topologyRevision, inputs)
	case proof != nil && n.config.StickyMotionAckRosterStamp:
		updated, committed, err = proof.TryCommitColdVelocities(ctx, actor, cell, topologyRevision, inputs)
	default:
		updated, committed, err = n.store.TryCommitColdVelocities(ctx, actor, cell, topologyRevision, inputs)
	}
	if err == nil && committed && len(updated) != len(batch) {
		err = authoritykv.ErrResultUnknown
	}
	if err != nil {
		if errors.Is(err, authoritykv.ErrResultUnknown) {
			n.load.motionBatches.unknown.Add(1)
		}
		for _, request := range batch {
			q.complete(request, mesh.Authority{}, err)
		}
		return nil, nil, err
	}
	if !committed {
		return nil, batch, nil
	}
	q.coldInputs.Add(uint64(len(updated)))
	commits := make([]tickVelocityCommit, len(batch))
	for i, record := range updated {
		records[recordIndices[i]] = record
		commits[i] = tickVelocityCommit{request: batch[i], owner: record.Authority, recordIndex: recordIndices[i]}
	}
	return commits, nil, nil
}
