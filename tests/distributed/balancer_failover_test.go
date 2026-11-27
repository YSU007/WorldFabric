package distributed_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func TestAutomaticBalancerResumesAfterWorkerKill(t *testing.T) {
	ha := startHACluster(t, func(config *mesh.Config) {
		configureLeaseFailover(config)
		config.Standby = append(config.Standby, mesh.Standby{Node: "middle", Cell: "middle"})
		config.AdminToken = "tests-distinct-admin"
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		config.BalanceLeader = "west"
		config.BalanceInterval = 150 * time.Millisecond
		config.BalanceFailover = true
		configureMeasuredRebalance(config)
	})
	c := ha.authorityCluster
	ctx, cancel := context.WithTimeout(c.ctx, 30*time.Second)
	defer cancel()
	kv, store := failoverStore(t, c.config, strings.Split(ha.endpoints(), ","))
	standbys := authorityAddresses(t, 2)
	replacement := "http://" + standbys[0]
	middle := "http://" + standbys[1]
	startGeometryWorker(c, "balancer-spare-west", "spare-west", replacement, ha.endpoints())
	startGeometryWorker(c, "balancer-middle", "middle", middle, ha.endpoints())

	prefix := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(authority.Namespace(c.config.World, c.config.Space))) + "/"
	roleKey := prefix + "balance-role"
	readHolder := func(ctx context.Context) (mesh.Identity, error) {
		row, found, err := kv.Get(ctx, roleKey)
		if err != nil {
			return mesh.Identity{}, err
		}
		if !found || row.LeaseID == 0 {
			return mesh.Identity{}, errors.New("leased automatic balancer is unavailable")
		}
		var actor mesh.Identity
		if err := json.Unmarshal(row.Data, &actor); err != nil {
			return mesh.Identity{}, err
		}
		key := prefix + "members/" + base64.RawURLEncoding.EncodeToString([]byte(actor.Node))
		member, exists, err := kv.Get(ctx, key)
		if err != nil {
			return mesh.Identity{}, err
		}
		if !exists || member.LeaseID != row.LeaseID {
			return mesh.Identity{}, errors.New("automatic balancer lost its member lease")
		}
		return actor, nil
	}
	var previous mesh.Identity
	waitFor(t, ctx, "the configured Worker holds automatic balance", func(ctx context.Context) error {
		holder, err := readHolder(ctx)
		if err != nil || holder.Node != "west" || store.CheckMember(ctx, holder) != nil {
			return fmt.Errorf("configured Worker has not claimed the role: %+v, %v", holder, err)
		}
		previous = holder
		return nil
	})
	initial, err := store.Topology(ctx)
	if err != nil || len(initial.Assignments) != 2 {
		t.Fatalf("initial layout: %+v, %v", initial, err)
	}

	c.westProcess.stop()
	var promoted mesh.Topology
	var newHolder mesh.Identity
	waitFor(t, ctx, "standby authority and a new automatic balancer", func(ctx context.Context) error {
		value, err := store.Topology(ctx)
		if err != nil || value.Version != initial.Version+1 || len(value.Assignments) != len(initial.Assignments) ||
			value.EffectiveGeometryVersion() != initial.EffectiveGeometryVersion() {
			return fmt.Errorf("waiting for same-geometry standby promotion: %+v, %v", value, err)
		}
		for _, assignment := range value.Assignments {
			if assignment.Cell == "west" && assignment.Node != "spare-west" {
				return fmt.Errorf("old west assignment still present: %+v", assignment)
			}
		}
		holder, err := readHolder(ctx)
		if err != nil || holder == previous || holder.Node == "west" || store.CheckMember(ctx, holder) != nil {
			return fmt.Errorf("waiting for a different active balancer: %+v, %v", holder, err)
		}
		promoted, newHolder = value, holder
		return nil
	})
	if err := store.CheckMember(ctx, previous); !errors.Is(err, authority.ErrNoMember) {
		t.Fatalf("previous balancer stayed registered after replacement: %v", err)
	}

	// Introduce real measured load after promotion. Only the periodic
	// policy may propose the geometry change; the fixture sends no plan.
	left := c.spawn(replacement, "balancer-west-load", measuredWestX)
	right := c.spawn(replacement, "balancer-middle-load", measuredMiddleX)
	before := map[foundation.EntityID]mesh.Authority{left.Entity: left, right.Entity: right}
	for _, row := range []mesh.Authority{left, right} {
		for _, id := range []string{"future-a", "future-b"} {
			command := haCommand(row.Entity, id, "balancer-test", "pending")
			timer := mesh.TimerRequest{ID: id, At: time.Now().UTC().Add(time.Hour), Command: command.Command}
			if err := c.call(ctx, replacement, "/v2/timer", timer, nil); err != nil {
				t.Fatalf("create measured timer load: %v", err)
			}
		}
	}
	var split mesh.Topology
	waitFor(t, ctx, "a new automatic split after balance takeover", func(ctx context.Context) error {
		live, err := store.Topology(ctx)
		if err != nil || live.Version != promoted.Version+1 || len(live.Assignments) != 3 {
			return fmt.Errorf("waiting for the new automatic plan: %+v, %v", live, err)
		}
		found := false
		for _, assignment := range live.Assignments {
			found = found || (assignment.Cell == "middle" && assignment.Node == "middle")
		}
		if !found || live.ChangeID == promoted.ChangeID ||
			live.EffectiveGeometryVersion() <= promoted.EffectiveGeometryVersion() {
			return fmt.Errorf("split did not activate the configured Cell: %+v", live)
		}
		split = live
		return nil
	})
	relocated := false
	for id, original := range before {
		row, err := store.GetActive(ctx, id)
		if err != nil || row.Authority.Entity != id || len(row.Timers) != 2 {
			t.Fatalf("new balance plan lost a canonical record or timer: id=%d, %v", id, err)
		}
		if row.Authority.Cell == "middle" && row.Authority.Epoch == original.Epoch+1 {
			relocated = true
		}
	}
	if !relocated {
		t.Fatal("automatic split did not migrate either loaded entity with a fresh epoch")
	}
	t.Logf("automatic balancer %s to %s, topology %d to %d to %d, committed change %s",
		previous.Node, newHolder.Node, initial.Version, promoted.Version, split.Version, split.ChangeID)
}
