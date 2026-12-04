package meshnode

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/protocol/mesh"
)

type leaseMembership struct {
	kv       *authoritykv.Etcd
	lease    authoritykv.Lease
	interval time.Duration
}

func (n *Node) attach(ctx context.Context, kv *authoritykv.Etcd) error {
	var lease authoritykv.Lease
	var err error
	if n.config.MemberLeaseTTL != 0 {
		lease, err = kv.GrantLease(ctx, int64(n.config.MemberLeaseTTL/time.Second))
		if err != nil {
			return err
		}
	}
	switch {
	case n.config.EventDeadlineWorkIndex:
		err = n.store.AttachWithEventDeadlineWorkIndex(ctx, n.member, lease.ID)
	case n.config.EventSettledWorkCache:
		err = n.store.AttachWithEventSettledWorkIndex(ctx, n.member, lease.ID)
	case n.config.EventTimerWorkCache:
		err = n.store.AttachWithEventTimerWorkIndex(ctx, n.member, lease.ID)
	case !n.config.ScopedWorkIndex:
		err = n.store.AttachWithLegacyScan(ctx, n.member, lease.ID)
	case lease.ID != 0:
		err = n.store.AttachLeased(ctx, n.member, lease.ID)
	default:
		err = n.store.Attach(ctx, n.member)
	}
	if err != nil {
		return err
	}
	if lease.ID != 0 {
		n.membership = &leaseMembership{
			kv: kv, lease: lease, interval: time.Duration(lease.TTLSeconds) * time.Second / 3,
		}
	}
	return nil
}

func (n *Node) runMembership(ctx context.Context) error {
	membership := n.membership
	ticker := time.NewTicker(membership.interval)
	defer ticker.Stop()
	confirmEnrollment := n.confirmsEarlyMembership()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			renew, cancel := context.WithTimeout(ctx, membership.interval)
			err := membership.kv.KeepAlive(renew, membership.lease.ID)
			cancel()
			if errors.Is(err, authoritykv.ErrLeaseExpired) || (err == nil && confirmEnrollment) {
				// Wait for the linearizable membership read to confirm that
				// this incarnation is gone. An early fence can remove its key
				// while the lease itself is still renewable.
				check, cancel := context.WithTimeout(ctx, membership.interval)
				err = n.store.CheckMember(check, n.identity())
				cancel()
				if errors.Is(err, authority.ErrNoMember) {
					if events := n.lifecycleJournal(); events != nil {
						n.recordWorkerEvent(ctx, events, runtimeevents.WorkerMembershipLost, "local_membership_absent", n.member.Node, "", 0)
					}
					return authoritykv.ErrLeaseExpired
				}
			}
			if err != nil && ctx.Err() == nil {
				slog.Debug("membership renewal deferred", "node", n.member.Node, "error", err)
			}
		}
	}
}

func (n *Node) configuredStandby() bool {
	for _, standby := range n.config.Standby {
		if standby.Node == n.member.Node && standby.Cell == n.member.Cell {
			return true
		}
	}
	return false
}

func (n *Node) runStandby(ctx context.Context) {
	// The detector can propose a takeover; only durable membership decides it.
	var probe *standbyProbe
	if n.config.StandbyFailureProbeGrace != 0 {
		probe = newStandbyProbe(n.http)
		if probe.client != nil {
			defer probe.client.CloseIdleConnections()
		}
	}
	ticker := time.NewTicker(min(n.membership.interval, standbyProbeInterval))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := n.promoteStandby(attempt, probe)
			cancel()
			if err != nil && ctx.Err() == nil {
				slog.Debug("standby promotion deferred", "node", n.member.Node, "error", err)
			}
		}
	}
}

func (n *Node) promoteStandby(ctx context.Context, probe *standbyProbe) error {
	top, err := n.currentTopology(ctx)
	if err != nil {
		if probe != nil {
			probe.resetFailures()
		}
		return err
	}
	current, found := top.byCell[n.member.Cell]
	if probe != nil && probe.reservation != nil {
		pending := probe.reservation
		switch {
		case found && current.Node == n.member.Node && top.value.ChangeID == pending.plan.ID:
			// Publication may have succeeded even if the acknowledgement was lost.
			return n.applyProbedFailover(ctx, probe)
		case top.revision != pending.revision || current.Node != pending.source.Member.Node:
			probe.reservation = nil
		}
	}
	if !found || current.Node == n.member.Node {
		if probe != nil {
			probe.resetFailures()
		}
		return nil
	}
	var source authority.LeasedMemberObservation
	if probe != nil && n.isProbePrimary(current.Node, current.Cell) {
		observed, err := n.store.ObserveLeasedMember(ctx, current.Node)
		if err == nil {
			if probe.reservation != nil && probe.reservation.source != observed {
				probe.reservation = nil
			}
			if observed.Member.Cell != current.Cell ||
				!probe.sourceUnreachable(ctx, observed.Member.Endpoint) {
				probe.resetFailures()
				return ctx.Err()
			}
			if !probe.recordFailure(top.revision, observed, time.Now(), n.config.StandbyFailureProbeGrace) {
				return nil
			}
			source = observed
		} else {
			probe.resetFailures()
			if !errors.Is(err, authority.ErrNoMember) {
				return err
			}
			if probe.reservation != nil {
				return n.applyProbedFailover(ctx, probe)
			}
		}
	} else {
		if probe != nil {
			probe.resetFailures()
		}
		if _, err := n.store.Member(ctx, current.Node); err == nil {
			return nil
		} else if !errors.Is(err, authority.ErrNoMember) {
			return err
		}
	}
	member, err := n.store.Member(ctx, n.member.Node)
	if errors.Is(err, authority.ErrNoMember) {
		return nil
	}
	if err != nil {
		return err
	}
	if member != n.member {
		return nil
	}

	id, err := randomID()
	if err != nil {
		return err
	}
	assignment, _ := configuredAssignment(n.config, n.member.Node)
	plan := mesh.TopologyPlan{
		ID: id, ExpectedVersion: top.value.Version, Assignments: slices.Clone(top.value.Assignments),
	}
	for i, candidate := range plan.Assignments {
		if candidate.Cell == current.Cell {
			plan.Assignments[i].Node = n.member.Node
			plan.Assignments[i].Zone = assignment.Zone
			break
		}
	}
	started := time.Now()
	if source != (authority.LeasedMemberObservation{}) {
		if probe.reservation == nil {
			probe.reservation = &standbyProbeReservation{plan: plan, source: source, revision: top.revision}
		}
		return n.applyProbedFailover(ctx, probe)
	}
	committed, err := n.store.ApplyFailover(ctx, plan, current.Node, n.identity())
	if err == nil {
		if events := n.lifecycleJournal(); events != nil {
			n.recordWorkerEvent(ctx, events, runtimeevents.WorkerMembershipLost, "member_absent", current.Node, plan.ID, committed.Version)
			n.recordWorkerEvent(ctx, events, runtimeevents.StandbyTakeover, "member_absent", current.Node, plan.ID, committed.Version)
		}
		slog.Info("standby took ownership of missing member cell", "old_node", current.Node,
			"node", n.member.Node, "cell", current.Cell, "topology_version", committed.Version,
			"promotion_duration", time.Since(started))
	}
	return err
}

func (n *Node) applyProbedFailover(ctx context.Context, probe *standbyProbe) error {
	reservation := probe.reservation
	committed, fenced, err := n.store.ApplyFailoverAfterProbe(ctx, reservation.plan, reservation.source, n.identity())
	if fenced && !reservation.reported {
		reservation.reported = true
		n.load.standbyEarlyFences.Add(1)
		slog.Info("standby confirmed early member fence", "old_node", reservation.source.Member.Node,
			"old_incarnation", reservation.source.Member.Incarnation, "node", n.member.Node, "cell", n.member.Cell,
			"change_id", reservation.plan.ID, "expected_topology_version", reservation.plan.ExpectedVersion)
	}
	if err == nil {
		if events := n.lifecycleJournal(); events != nil {
			reason := "membership_reconciled"
			if fenced {
				reason = "fenced_after_probe"
			}
			n.recordWorkerEvent(ctx, events, runtimeevents.WorkerMembershipLost, reason, reservation.source.Member.Node, reservation.plan.ID, committed.Version)
			n.recordWorkerEvent(ctx, events, runtimeevents.StandbyTakeover, reason, reservation.source.Member.Node, reservation.plan.ID, committed.Version)
		}
		slog.Info("standby took ownership after source probe", "old_node", reservation.source.Member.Node,
			"node", n.member.Node, "cell", n.member.Cell, "topology_version", committed.Version, "early_fence", fenced)
	} else if !errors.Is(err, authority.ErrConflict) && !errors.Is(err, authority.ErrFenced) {
		return err // Resolve the same plan and fence after an ambiguous result.
	}
	probe.reservation = nil
	probe.resetFailures()
	return err
}
