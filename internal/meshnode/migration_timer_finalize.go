package meshnode

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"time"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

const finalizeTimerPath = "/internal/v5/finalize-timer-transfer"

func (n *Node) finalizeDueTimerAtTarget(ctx context.Context, prepared authority.Record, target mesh.Member) (authority.Record, error) {
	m := prepared.Migration
	notice := mesh.FinalizeTimerTransferNotice{
		MigrationNotice: mesh.MigrationNotice{Entity: prepared.Authority.Entity, MigrationID: m.ID},
		Source:          n.identity(), PrepareRevision: prepared.Revision, OperationID: m.Key.ID, Digest: m.Key.Digest,
	}
	attempt, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	client := *n.http
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	n.load.timerTargetFinalize.requested.Add(1)
	peerErr := mesh.Call(attempt, &client, target.Endpoint, finalizeTimerPath, n.config.Secret, notice, nil)
	var response *mesh.HTTPError
	if errors.As(peerErr, &response) && response.MissingRoute() {
		n.load.timerTargetFinalize.unsupported.Add(1)
		return n.driveMigration(ctx, prepared)
	}

	// Do not infer settlement or rollback from any other peer response. A
	// later Tick can recover the original prepared row if no commit is visible.
	current, err := n.store.ConfirmFinalizedDueTimerTransfer(ctx, m.Target, notice.Source, timerFinalizeRef(notice))
	if err != nil {
		n.load.timerTargetFinalize.unresolved.Add(1)
		return prepared, errors.Join(authoritykv.ErrResultUnknown, peerErr, err)
	}
	n.load.timerTargetFinalize.confirmed.Add(1)
	if n.config.EventWorkMarkerDepartures && n.workIndex != nil {
		n.workIndex.NoteEventMarkerDeparture(n.member.Node, current)
	}
	return current, nil
}

func (n *Node) acceptFinalizeTimerTransfer(ctx context.Context, notice mesh.FinalizeTimerTransferNotice) error {
	if n.store == nil {
		return ErrPersistentMode
	}
	applied, err := n.store.FinalizeDueTimerTransfer(ctx, n.identity(), notice.Source, timerFinalizeRef(notice))
	if applied && err == nil {
		n.load.timerTargetFinalize.targetApplied.Add(1)
	}
	if err != nil {
		return err
	}
	// Publish from the current committed authority and topology before
	// replying. The V5 inventory recovers a failed publication.
	if err := n.acceptTimerActivation(ctx, notice.MigrationNotice); err != nil {
		return errors.Join(authoritykv.ErrResultUnknown, err)
	}
	return nil
}

func timerFinalizeRef(notice mesh.FinalizeTimerTransferNotice) authority.TimerFinalizeRef {
	return authority.TimerFinalizeRef{
		HandoffRef: authority.HandoffRef{Entity: notice.Entity, ID: notice.MigrationID},
		Key:        authority.CommandKey{ID: notice.OperationID, Digest: notice.Digest}, PrepareRevision: notice.PrepareRevision,
	}
}

type timerTargetFinalizeMetrics struct {
	requested     atomic.Uint64
	confirmed     atomic.Uint64
	unsupported   atomic.Uint64
	unresolved    atomic.Uint64
	targetApplied atomic.Uint64
}

func (m *timerTargetFinalizeMetrics) writeMetrics(out io.Writer) {
	const name = "dwe_world_timer_target_finalize_total"
	fmt.Fprintf(out, "# HELP %s Timer target finalize requests, observations and acknowledged target CAS writes.\n# TYPE %s counter\n", name, name)
	for _, counter := range []struct {
		kind  string
		value uint64
	}{
		{"requested", m.requested.Load()}, {"confirmed", m.confirmed.Load()},
		{"unsupported", m.unsupported.Load()}, {"unresolved", m.unresolved.Load()},
		{"target_applied", m.targetApplied.Load()},
	} {
		fmt.Fprintf(out, "%s{kind=\"%s\"} %d\n", name, counter.kind, counter.value)
	}
}
