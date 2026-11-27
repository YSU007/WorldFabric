package meshnode

import (
	"context"
	"errors"
	"net/http"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

const (
	directMotionBatchPath     = "/internal/v5/direct-motion-batch"
	directHandoffRejectedCode = "direct_handoff_rejected"
)

// tryDirectTickHandoff returns the original IDs for classic Prepare only
// when the peer explicitly declined the protocol or the transaction.
func (n *Node) tryDirectTickHandoff(ctx context.Context, records []authority.Record, task tickHandoffTask, now time.Time, topologyRevision int64) ([]authority.HandoffRef, bool, error) {
	top := n.topology.Load()
	if top == nil || topologyRevision <= 0 || top.revision != topologyRevision {
		return nil, false, nil
	}
	assignment, ok := top.byCell[task.cell]
	if !ok || assignment.Node == n.member.Node {
		return nil, false, nil
	}
	for _, index := range task.indices {
		row := records[index]
		cell, _ := n.batchDestination(row, top, now)
		if cell != task.cell || row.Revision <= 0 || row.Fencing == "" {
			return nil, false, nil
		}
	}
	members, err := n.peers(ctx)
	if err != nil {
		return nil, false, nil
	}
	peer, ok := members[assignment.Node]
	if !ok || peer.Cell != task.cell {
		return nil, false, nil
	}
	refs, err := tickHandoffMoves(records, task.indices)
	if err != nil {
		return nil, true, err
	}
	request := mesh.DirectMotionBatchNotice{
		Source: n.identity(), Target: mesh.Identity{Node: peer.Node, Incarnation: peer.Incarnation},
		TopologyRevision: topologyRevision, GeometryVersion: top.value.EffectiveGeometryVersion(),
		Cutoff: now.UTC(), Step: n.config.TickInterval, Moves: make([]mesh.DirectMotionMove, len(refs)),
	}
	for i, index := range task.indices {
		row := records[index]
		request.Moves[i] = mesh.DirectMotionMove{
			MigrationNotice: mesh.MigrationNotice{Entity: refs[i].Entity, MigrationID: refs[i].ID},
			Revision:        row.Revision, Epoch: row.Authority.Epoch, Version: row.State.Version, Fence: row.Fencing,
		}
	}
	started := time.Now()
	err = n.callDirectMotionBatch(ctx, peer.Endpoint, request)
	n.load.observeHandoffBatchStage(handoffBatchDirect, started, err)
	if directHandoffCanFallback(err) {
		return refs, false, nil
	}
	participants := uint64(len(refs))
	n.load.handoffBatches.Add(1)
	n.load.batchedHandoffs.Add(participants)
	n.load.handoffs.Add(participants)
	defer func() { n.load.handoffNanos.Add(int64(time.Since(started)) * int64(participants)) }()

	if err == nil {
		witnessStart := time.Now()
		var confirmed []authority.Record
		confirmed, err = n.store.ConfirmFinalizedTickHandoffBatch(ctx, request.Target, request.Source, refs)
		if err == nil {
			for i, row := range confirmed {
				if !matchesDirectHandoff(row, request, request.Moves[i]) {
					err = authority.ErrConflict
					break
				}
			}
		}
		n.load.observeHandoffBatchStage(handoffBatchDirectWitness, witnessStart, err)
		if err == nil {
			for i, row := range confirmed {
				records[task.indices[i]] = row
			}
			return nil, true, nil
		}
	}
	n.load.handoffBatchRecoveries.Add(1)
	return nil, true, n.observeUncertainDirectHandoff(ctx, records, task.indices, request, err)
}

func (n *Node) callDirectMotionBatch(ctx context.Context, endpoint string, request mesh.DirectMotionBatchNotice) error {
	attempt, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	client := *n.http
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return mesh.Call(attempt, &client, endpoint, directMotionBatchPath, n.config.Secret, request, &mesh.Empty{})
}

func directHandoffCanFallback(err error) bool {
	if missingHandoffBatchEndpoint(err) {
		return true
	}
	var response *mesh.HTTPError
	return errors.As(err, &response) && response.Status == http.StatusConflict && response.Code == directHandoffRejectedCode
}

func directHandoffRejected(err error) bool {
	return !errors.Is(err, authoritykv.ErrResultUnknown) &&
		(errors.Is(err, authority.ErrConflict) || errors.Is(err, authority.ErrFrozen) || errors.Is(err, authority.ErrFenced) ||
			errors.Is(err, authority.ErrNoMember) || errors.Is(err, authority.ErrHandoffBatchLimit) || errors.Is(err, authoritykv.ErrTransactionLimit))
}

func (n *Node) acceptDirectMotionBatch(ctx context.Context, request mesh.DirectMotionBatchNotice) error {
	if n.store == nil {
		return ErrPersistentMode
	}
	if !n.config.DurableDirectHandoff {
		return authority.ErrConflict
	}
	if len(request.Moves) == 0 || len(request.Moves) > authority.MaxHandoffBatch || request.TopologyRevision <= 0 || request.Cutoff.IsZero() {
		return entity.ErrInvalid
	}
	switch n.config.SimulationMode {
	case "", simulation.FixedTick, simulation.Hybrid:
	default:
		return authority.ErrConflict
	}
	target := n.identity()
	if request.Target != target || request.Step != n.config.TickInterval {
		return authority.ErrConflict
	}
	if err := n.store.CommitDirectTickHandoffBatch(ctx, target, request); err != nil {
		return err
	}
	refs := make([]authority.HandoffRef, len(request.Moves))
	for i, move := range request.Moves {
		refs[i] = authority.HandoffRef{Entity: move.Entity, ID: move.MigrationID}
	}
	confirmed, err := n.store.ConfirmFinalizedTickHandoffBatch(ctx, target, request.Source, refs)
	if err != nil {
		return errors.Join(authoritykv.ErrResultUnknown, err)
	}
	if err := n.install(confirmed...); err != nil {
		return errors.Join(authoritykv.ErrResultUnknown, err)
	}
	return nil
}

func matchesDirectHandoff(row authority.Record, request mesh.DirectMotionBatchNotice, move mesh.DirectMotionMove) bool {
	m := row.Migration
	return row.Authority.Entity == move.Entity && row.Revision > move.Revision && !row.Deleted &&
		m != nil && m.TickFinalizeMembers == 0 && m.ID == move.MigrationID && (m.Stage == authority.Committed || m.Stage == authority.Forwarding) &&
		m.Source == request.Source && m.Target == request.Target && m.GeometryVersion == request.GeometryVersion &&
		m.SourceEpoch == move.Epoch && m.SourceFencing == move.Fence && m.TargetEpoch == move.Epoch+1 &&
		m.Destination.ID == move.Entity && m.Destination.Version == move.Version+1 && row.Authority.Epoch == m.TargetEpoch &&
		row.Authority.Cell == m.TargetCell && row.Authority.Node == request.Target.Node && row.Authority.Incarnation == request.Target.Incarnation &&
		m.TargetFencing != "" && row.Fencing == m.TargetFencing
}

// An ambiguous direct write may still be in flight. Observe the original
// IDs without asking either node to repeat the motion or its publication.
func (n *Node) observeUncertainDirectHandoff(ctx context.Context, records []authority.Record, indices []int, request mesh.DirectMotionBatchNotice, cause error) error {
	ids := make([]foundation.EntityID, len(request.Moves))
	for i, move := range request.Moves {
		ids[i] = move.Entity
	}
	current, err := n.store.ReadHandoffBatch(ctx, ids)
	if err != nil {
		n.load.handoffFailures.Add(uint64(len(ids)))
		return errors.Join(authoritykv.ErrResultUnknown, cause, err)
	}
	var committedRevision int64
	for i, row := range current {
		move := request.Moves[i]
		status, err := n.store.InspectMigration(ctx, move.Entity, move.MigrationID)
		m := status.Metadata
		if err != nil || status.Evidence != authority.MigrationEvidenceTerminal ||
			status.Revision <= move.Revision || status.Revision > row.Revision || row.Authority.Entity != move.Entity ||
			(committedRevision != 0 && status.Revision != committedRevision) || m == nil || m.Stage != authority.Committed ||
			m.Source != request.Source || m.Target != request.Target || m.SourceEpoch != move.Epoch || m.TargetEpoch != move.Epoch+1 ||
			m.GeometryVersion != request.GeometryVersion || m.DestinationVersion != move.Version+1 {
			n.load.handoffFailures.Add(uint64(len(ids)))
			return errors.Join(authoritykv.ErrResultUnknown, cause, err)
		}
		committedRevision = status.Revision
	}
	// An atomic outcome must be proved for the whole group before updating
	// any source publication inputs. The rows can reflect newer writes.
	for i, row := range current {
		records[indices[i]] = row
	}
	return nil
}
