package distributed_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/protocol/mesh"
)

func TestPendingJoinSurvivesPeerResponseLossAndAuthorityMove(t *testing.T) {
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.AdminToken = "join-fixture-admin"
	})
	_, store := failoverStore(t, c.config, []string{c.store})
	const id, claimant = "join-durable-fixture", "gateway-one"
	creation := mesh.PendingJoinCreateRequest{
		ID: id, Spec: entity.Spec{Kind: "pending-player", Position: foundation.Vec2{X: 2}}, TTL: time.Minute,
	}

	for _, path := range []string{
		mesh.PendingJoinCreatePath, mesh.PendingJoinLookupPath, mesh.PendingJoinClaimPath, mesh.PendingJoinRoutedClaimPath,
	} {
		for _, wrong := range []string{"", c.config.ClientToken, c.config.AdminToken} {
			err := mesh.Call(c.ctx, c.client, c.east, path, wrong, mesh.Empty{}, nil)
			if !httpStatus(err, http.StatusUnauthorized) {
				t.Fatalf("untrusted %s returned %v", path, err)
			}
		}
	}
	for _, field := range []string{"now", "deadline", "scope", "actor"} {
		err := mesh.Call(c.ctx, c.client, c.east, mesh.PendingJoinCreatePath, c.config.Secret, map[string]any{
			"id": id, "spec": creation.Spec, "ttl": creation.TTL, field: "override",
		}, nil)
		if !httpStatus(err, http.StatusBadRequest) {
			t.Fatalf("request-controlled %s returned %v", field, err)
		}
	}

	west, err := profilemesh.New(c.config, []string{c.west}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	if missing, found, err := west.LookupPendingJoin(c.ctx, id); err != nil || found || missing.Entity != 0 {
		t.Fatalf("lookup before allocation: %+v %t %v", missing, found, err)
	}
	err = mesh.Call(c.ctx, c.client, c.west, mesh.PendingJoinCreatePath, c.config.Secret, creation, nil)
	if !httpStatus(err, http.StatusConflict) {
		t.Fatalf("wrong owner accepted a fresh reservation: %v", err)
	}

	c.eastProxy.dropNextSpawn.Store(true)
	before := time.Now()
	reserved, err := west.CreatePendingJoin(c.ctx, creation.ID, creation.Spec, creation.TTL)
	after := time.Now()
	if err != nil || c.eastProxy.spawnDrops.Load() != 1 || reserved.Entity == 0 || reserved.State != profile.JoinPending ||
		reserved.Deadline.Before(before.Add(creation.TTL)) || reserved.Deadline.After(after.Add(creation.TTL)) {
		t.Fatalf("reserve after response loss: %+v %v, dropped=%d", reserved, err, c.eastProxy.spawnDrops.Load())
	}

	current := failoverRecord(t, c.ctx, store, reserved.Entity)
	if current.Authority.Node != "east" || len(current.Timers) != 1 || !current.Timers[0].At.Equal(reserved.Deadline) {
		t.Fatalf("initial authority and pending deadline disagree: %+v", current.Authority)
	}
	if repeated, err := west.CreatePendingJoin(c.ctx, creation.ID, creation.Spec, 2*creation.TTL); err != nil ||
		repeated.Entity != reserved.Entity || !repeated.Deadline.Equal(reserved.Deadline) || repeated.State != profile.JoinPending {
		t.Fatalf("repeated reserve changed the deadline or actor: %+v %v", repeated, err)
	}
	changed := creation.Spec
	changed.Kind = "conflicting-player"
	if _, err := west.CreatePendingJoin(c.ctx, creation.ID, changed, creation.TTL); !errors.Is(err, profile.ErrConflict) {
		t.Fatalf("same ID with conflicting state returned %v", err)
	}

	moved := c.awaitCommand(c.east, moveRequest("move-unclaimed-join", reserved.Entity, -2))
	requireAuthority(t, moved, reserved.Entity, "west", current.Authority.Epoch+1)
	claim := mesh.PendingJoinClaimRequest{ID: creation.ID, Entity: reserved.Entity, Claimant: claimant}
	stale := mesh.RoutedPendingJoinClaim{Claim: claim, Authority: current.Authority, Fencing: current.Fencing}
	err = mesh.Call(c.ctx, c.client, c.east, mesh.PendingJoinRoutedClaimPath, c.config.Secret, stale, nil)
	if !httpStatus(err, http.StatusConflict) {
		t.Fatalf("old epoch and fence returned %v", err)
	}
	if pending := failoverRecord(t, c.ctx, store, reserved.Entity); pending.Authority != moved ||
		len(pending.Timers) != 1 || !pending.Timers[0].At.Equal(reserved.Deadline) {
		t.Fatalf("stale routed request or migration lost the pending timer: %+v", pending.Authority)
	}

	// Enter through east, route to west and drop the successful response.
	// The same claimant can recover while the current owner is unavailable.
	eastProxy, err := profilemesh.New(c.config, []string{c.eastProxy.endpoint}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	c.eastProxy.dropNextJoinClaim.Store(true)
	if _, err := eastProxy.ClaimPendingJoin(c.ctx, id, reserved.Entity, claimant); !errors.Is(err, profilemesh.ErrUnavailable) ||
		c.eastProxy.joinClaimDrops.Load() != 1 {
		t.Fatalf("claim did not lose a successful response: %v drops=%d", err, c.eastProxy.joinClaimDrops.Load())
	}
	canonical := failoverRecord(t, c.ctx, store, reserved.Entity)
	if canonical.Authority != moved || len(canonical.Timers) != 0 || canonical.State.Position.X != -2 {
		t.Fatalf("claim did not remove the timer at its current owner: %+v", canonical.Authority)
	}
	c.westProcess.stop()

	confirmed, err := eastProxy.ClaimPendingJoin(c.ctx, id, reserved.Entity, claimant)
	if err != nil || confirmed.State != profile.JoinClaimed || confirmed.Entity != reserved.Entity ||
		!confirmed.Deadline.Equal(reserved.Deadline) {
		t.Fatalf("same claimant could not replay with owner stopped: %+v %v", confirmed, err)
	}
	if _, err := eastProxy.ClaimPendingJoin(c.ctx, id, reserved.Entity, "gateway-two"); !errors.Is(err, profile.ErrConflict) {
		t.Fatalf("new claimant reusing the grant returned %v", err)
	}
	if _, err := eastProxy.ClaimPendingJoin(c.ctx, id, reserved.Entity+1, claimant); !errors.Is(err, profile.ErrConflict) {
		t.Fatalf("claim for a different actor returned %v", err)
	}
	if looked, found, err := eastProxy.LookupPendingJoin(c.ctx, id); err != nil || !found || looked.State != profile.JoinClaimed ||
		looked.Entity != confirmed.Entity || !looked.Deadline.Equal(confirmed.Deadline) {
		t.Fatalf("trusted lookup with owner stopped: %+v %t %v", looked, found, err)
	}
	if after := failoverRecord(t, c.ctx, store, reserved.Entity); after.Revision != canonical.Revision {
		t.Fatalf("claim replay wrote the canonical actor: revisions %d and %d", canonical.Revision, after.Revision)
	}

	const forgotten = "forgotten-join"
	ghost, err := eastProxy.CreatePendingJoin(c.ctx, forgotten, creation.Spec, 150*time.Millisecond)
	if err != nil || ghost.Entity == reserved.Entity || ghost.State != profile.JoinPending {
		t.Fatalf("second reservation failed: %+v %v", ghost, err)
	}
	waitFor(t, c.ctx, "unclaimed durable join expires", func(ctx context.Context) error {
		record, err := store.Get(ctx, ghost.Entity)
		if err != nil {
			return err
		}
		if !record.Deleted || len(record.Timers) != 0 {
			return fmt.Errorf("unclaimed entity retained: entity=%d timers=%d", record.Authority.Entity, len(record.Timers))
		}
		return nil
	})
	expired, found, err := eastProxy.LookupPendingJoin(c.ctx, forgotten)
	if err != nil || !found || expired.State != profile.JoinExpired || expired.Entity != ghost.Entity ||
		!expired.Deadline.Equal(ghost.Deadline) {
		t.Fatalf("expired durable grant disappeared: %+v %t %v", expired, found, err)
	}
	if _, err := eastProxy.ClaimPendingJoin(c.ctx, forgotten, ghost.Entity, claimant); !errors.Is(err, profile.ErrJoinExpired) {
		t.Fatalf("expired lease admitted claimant: %v", err)
	}
}
