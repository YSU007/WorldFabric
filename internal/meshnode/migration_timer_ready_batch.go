package meshnode

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

const dueReadyBatchWindow = time.Millisecond

type dueReadyTickKey struct{}

type dueReadyRoute struct {
	target   mesh.Identity
	geometry uint64
}

type dueReadyCohorts struct {
	mu     sync.Mutex
	open   map[dueReadyRoute]*dueReadyCohort
	width  int
	window time.Duration
}

type dueReadyCohort struct {
	notice   mesh.MigrationBatchNotice
	start    time.Time
	deadline time.Time
	full     chan struct{}
	done     chan struct{}
	result   dueReadyResult
	err      error
}

type dueReadyResult uint8

const (
	dueReadySingleton dueReadyResult = iota
	dueReadyAcknowledged
	dueReadyUnsupported
	dueReadyReconcile
	dueReadyCanceled
	dueReadyResults
)

func (n *Node) askTickReady(ctx context.Context, record authority.Record) error {
	m := record.Migration
	id := record.Authority.Entity
	cohorts, _ := ctx.Value(dueReadyTickKey{}).(*dueReadyCohorts)
	if cohorts == nil || !n.config.DurableEventTimerReadyBatch || m.Source != n.identity() || !record.ProvesDueTimerTransfer() {
		return n.askReady(ctx, id, m)
	}
	result, err := cohorts.ask(ctx, n, dueReadyRoute{m.Target, m.GeometryVersion}, mesh.MigrationNotice{Entity: id, MigrationID: m.ID})
	switch result {
	case dueReadySingleton, dueReadyUnsupported:
		return n.askReady(ctx, id, m)
	case dueReadyReconcile:
		// A peer error can follow an applied batch write or another job
		// advancing part of the cohort. Only revisit a still-pending
		// original ID; driveMigration checks the canonical record before
		// advancing or aborting it.
		current, readErr := n.store.Get(ctx, id)
		if readErr != nil {
			return errors.Join(err, readErr)
		}
		if latest := current.Migration; latest != nil && latest.ID == m.ID && latest.Stage == authority.Transferring &&
			latest.Source == m.Source && latest.Target == m.Target && !current.Deleted && n.owns(current) {
			return n.askReady(ctx, id, latest)
		}
	}
	return err
}

// The first existing job that joins a cohort drives transport. Each task
// holds only its own stripe. No additional goroutine outlives the Tick.
func (q *dueReadyCohorts) ask(ctx context.Context, n *Node, route dueReadyRoute, move mesh.MigrationNotice) (dueReadyResult, error) {
	if err := ctx.Err(); err != nil {
		return dueReadyCanceled, err
	}
	q.mu.Lock()
	group := q.open[route]
	now := time.Now()
	first := group == nil || !now.Before(group.deadline)
	if first {
		group = &dueReadyCohort{
			notice: mesh.MigrationBatchNotice{Source: n.identity(), Moves: make([]mesh.MigrationNotice, 0, q.width)},
			start:  now, deadline: now.Add(q.window), full: make(chan struct{}), done: make(chan struct{}),
		}
		if q.open == nil {
			q.open = make(map[dueReadyRoute]*dueReadyCohort)
		}
		q.open[route] = group
	}
	group.notice.Moves = append(group.notice.Moves, move)
	if len(group.notice.Moves) == q.width {
		delete(q.open, route)
		close(group.full)
	}
	q.mu.Unlock()
	if !first {
		select {
		case <-group.done:
			return group.result, group.err
		case <-ctx.Done():
			return dueReadyCanceled, ctx.Err()
		}
	}

	timer := time.NewTimer(time.Until(group.deadline))
	select {
	case <-timer.C:
	case <-group.full:
	case <-ctx.Done():
	}
	timer.Stop()
	q.mu.Lock()
	if q.open[route] == group {
		delete(q.open, route)
	}
	formed := time.Since(group.start)
	q.mu.Unlock()
	group.result, group.err = n.sendDueReadyCohort(ctx, route.target, group.notice)
	n.load.dueReadyBatch.observe(len(group.notice.Moves), group.result, formed)
	close(group.done)
	return group.result, group.err
}

func (n *Node) sendDueReadyCohort(ctx context.Context, target mesh.Identity, notice mesh.MigrationBatchNotice) (dueReadyResult, error) {
	if err := ctx.Err(); err != nil {
		return dueReadyCanceled, err
	}
	if len(notice.Moves) == 1 {
		return dueReadySingleton, nil
	}
	member, err := n.targetMember(ctx, target.Node, target.Incarnation)
	if err != nil {
		return dueReadyReconcile, err
	}
	attempt, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	client := *n.http
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	var ack *mesh.Empty
	err = mesh.Call(attempt, &client, member.Endpoint, readyDueTimersPath, n.config.Secret, notice, &ack)
	var response *mesh.HTTPError
	switch {
	case err == nil && ack != nil:
		return dueReadyAcknowledged, nil
	case err == nil:
		return dueReadyReconcile, errors.New("missing due timer Ready batch acknowledgement")
	case errors.As(err, &response) && response.MissingRoute():
		return dueReadyUnsupported, nil
	default:
		return dueReadyReconcile, err
	}
}
