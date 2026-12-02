package meshnode

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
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
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			renew, cancel := context.WithTimeout(ctx, membership.interval)
			err := membership.kv.KeepAlive(renew, membership.lease.ID)
			cancel()
			if errors.Is(err, authoritykv.ErrLeaseExpired) {
				// Wait for the linearizable membership read to confirm that
				// this incarnation is gone before asking the supervisor to restart it.
				check, cancel := context.WithTimeout(ctx, membership.interval)
				err = n.store.CheckMember(check, n.identity())
				cancel()
				if errors.Is(err, authority.ErrNoMember) {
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
	// Lease renewal and the standby's observation of a revoked lease have
	// independent schedules. Only the store may establish lease absence.
	ticker := time.NewTicker(min(n.membership.interval, 200*time.Millisecond))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := n.promoteStandby(attempt)
			cancel()
			if err != nil && ctx.Err() == nil {
				slog.Debug("standby promotion deferred", "node", n.member.Node, "error", err)
			}
		}
	}
}

func (n *Node) promoteStandby(ctx context.Context) error {
	top, err := n.currentTopology(ctx)
	if err != nil {
		return err
	}
	current, found := top.byCell[n.member.Cell]
	if !found || current.Node == n.member.Node {
		return nil
	}
	if _, err := n.store.Member(ctx, current.Node); err == nil {
		return nil
	} else if !errors.Is(err, authority.ErrNoMember) {
		return err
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
	committed, err := n.store.ApplyFailover(ctx, plan, current.Node, n.identity())
	if err == nil {
		slog.Info("standby took ownership of missing member cell", "old_node", current.Node,
			"node", n.member.Node, "cell", current.Cell, "topology_version", committed.Version,
			"promotion_duration", time.Since(started))
	}
	return err
}
