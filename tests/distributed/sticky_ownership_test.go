package distributed_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/gateway"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/protocol/mesh"
)

// The physical observer, query ingress, and sticky authority start in
// different cells after movement. Only the authority Worker is restarted.
func TestNativeStickyAuthorityCrossesGeometryAndRecovers(t *testing.T) {
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.DurableStickyOwnership = true
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		config.CacheMaxAge = 35 * time.Millisecond
		config.AdminToken = "sticky-authority-fixture-admin"
	})
	_, store := failoverStore(t, c.config, []string{c.store})
	topology := c.topology(c.west)
	if !topology.StickyOwnership {
		t.Fatal("durable topology did not advertise sticky authority")
	}

	var initial mesh.Authority
	spec := entity.Spec{
		Kind: mmo.KindNPC, Position: foundation.Vec2{X: 0.04},
		Components: map[string]entity.Component{
			"public":  {Public: true, Data: []byte("retains-owner")},
			"private": {Data: []byte("authority-only")},
		},
	}
	if err := c.call(c.ctx, c.east, "/v1/spawn", spec, &initial); err != nil {
		t.Fatal(err)
	}
	requireAuthority(t, initial, initial.Entity, "east", 1)
	if initial.Cell != "east" {
		t.Fatalf("spawn authority is not anchored to east: %+v", initial)
	}
	velocity := mesh.CommandRequest{ID: "sticky-motion", Command: entity.Command{
		Target: initial.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: -2},
	}}
	requireAuthority(t, c.awaitCommand(c.west, velocity), initial.Entity, initial.Node, initial.Epoch)
	waitFor(t, c.ctx, "fixed Tick crossed the border without changing authority", func(ctx context.Context) error {
		row, placement, err := store.GetActivePlacement(ctx, initial.Entity)
		if err != nil {
			return err
		}
		if row.Authority != initial || row.Migration != nil {
			t.Fatalf("ordinary motion transferred sticky authority: %+v", row)
		}
		if row.State.Position.X >= 0 || placement.Cell != "west" ||
			placement.GeometryVersion != topology.EffectiveGeometryVersion() {
			return fmt.Errorf("position and geometry have not crossed: x=%g placement=%+v", row.State.Position.X, placement)
		}
		return nil
	})
	stop := mesh.CommandRequest{ID: "sticky-stop", Command: entity.Command{Target: initial.Entity, Kind: entity.SetVelocity}}
	requireAuthority(t, c.awaitCommand(c.west, stop), initial.Entity, initial.Node, initial.Epoch)
	move := moveRequest("sticky-explicit-move", initial.Entity, -19)
	requireAuthority(t, c.awaitCommand(c.west, move), initial.Entity, initial.Node, initial.Epoch)
	visible := c.awaitView(c.west, authorityRegion(-19), initial.Entity, -19, "public", "retains-owner")
	if visible.Components["private"] != nil {
		t.Fatal("remote query exposed private state")
	}
	original := failoverRecord(t, c.ctx, store, initial.Entity)
	if original.Authority != initial || original.Migration != nil {
		t.Fatalf("explicit move changed sticky authority: %+v", original)
	}

	// A pure west physical selector is answered by the east authority's feed.
	// Read the real wire frame before restart to capture its old generation.
	var firstFrame mesh.ReplicaFrame
	physicalSelection := foundation.Bounds{Min: foundation.Vec2{X: -24, Y: -1}, Max: foundation.Vec2{X: -18, Y: 1}}
	frameRequest := mesh.ReplicaRequest{Bounds: physicalSelection, TopologyVersion: topology.Version}
	if err := mesh.Call(c.ctx, c.client, c.east, "/internal/v1/replica", c.config.Secret, frameRequest, &firstFrame); err != nil {
		t.Fatal(err)
	}
	requireStickyFrame(t, firstFrame, initial, -19, true)

	// The retained client AOI rectangle stays strictly west of x=0.
	const joinCredential = "sticky-authority-gateway-fixture"
	gateAddress := authorityAddresses(t, 1)[0]
	gateEndpoint := "http://" + gateAddress
	gate := startService(t, c.work, "gateway-sticky-authority", buildGateway(t, c),
		"-listen", gateAddress, "-mesh", c.configPath, "-worlds", c.west, "-join-token", joinCredential, "-retain-remote-regions")
	waitHealthy(t, c.ctx, "sticky gateway", c.client, gateEndpoint, gate)
	join := func(name string) gateway.JoinResponse {
		t.Helper()
		var player gateway.JoinResponse
		if err := mesh.Call(c.ctx, c.client, gateEndpoint, "/v1/join", joinCredential, profile.JoinRequest{
			Name: name, Position: foundation.Vec2{X: -26},
		}, &player); err != nil {
			t.Fatal(err)
		}
		return player
	}
	first, second := join("west-camera-first"), join("west-camera-second")
	observe := func(player gateway.JoinResponse, x float64) {
		t.Helper()
		waitFor(t, c.ctx, fmt.Sprintf("gateway session sees exactly one remote entity at x=%g", x), func(ctx context.Context) error {
			var response gateway.ObserveResponse
			if err := mesh.Call(ctx, c.client, gateEndpoint, "/v1/observe", player.Token, gateway.ObserveRequest{}, &response); err != nil {
				return err
			}
			matches := 0
			for _, position := range response.Positions {
				if position.Entity == initial.Entity {
					if position.Position.X != x || position.Position.Y != 0 {
						return fmt.Errorf("received stale remote position %+v", position.Position)
					}
					matches++
				}
			}
			if matches != 1 {
				return fmt.Errorf("one authoritative view expected, got %d", matches)
			}
			return nil
		})
	}
	observe(first, -19)
	observe(second, -19)

	// A valid topology edit and explicit rebalance must fail without modifying
	// the immutable mode, version, or geometry.
	assignments := slices.Clone(topology.Assignments)
	for i := range assignments {
		if assignments[i].Cell == "west" {
			assignments[i].Bounds.Max.X = -2
		} else {
			assignments[i].Bounds.Min.X = -2
		}
	}
	plan := mesh.TopologyPlan{ID: "unsupported-sticky-edit", ExpectedVersion: topology.Version, Assignments: assignments}
	if err := c.adminCall(c.ctx, c.west, "/v3/topology", plan, nil); err == nil {
		t.Fatal("sticky topology accepted a boundary change")
	}
	if err := c.adminCall(c.ctx, c.west, "/v3/rebalance", mesh.Empty{}, nil); err == nil {
		t.Fatal("sticky topology accepted rebalance")
	}

	due := time.Now().UTC().Add(2 * time.Second)
	timer := mesh.TimerRequest{ID: "overdue-sticky-move", At: due, Command: entity.Command{
		Target: initial.Entity, Kind: entity.MoveAndSetComponent, Vector: foundation.Vec2{X: -22},
		Key: "arrival", Component: entity.Component{Public: true, Data: []byte("settled-once")},
	}}
	if err := c.call(c.ctx, c.west, "/v2/timer", timer, nil); err != nil {
		t.Fatal(err)
	}
	preRestart := failoverRecord(t, c.ctx, store, initial.Entity)
	if len(preRestart.Timers) != 1 || preRestart.Authority != initial || preRestart.Fencing != original.Fencing {
		t.Fatalf("timer installation changed authority or was not durable: %+v", preRestart)
	}
	c.eastProcess.stop()
	if !time.Now().Before(due) {
		t.Fatal("fixture failed to stop the authority before the timer deadline")
	}
	waitForTime(t, c.ctx, due)
	tap := startSupplierReplicaTap(t, c.east, c.config.Secret)
	c.eastProcess = startService(t, c.work, "east-sticky-restart", c.world,
		"-mesh", c.configPath, "-node", "east", "-listen", strings.TrimPrefix(c.east, "http://"),
		"-advertise", tap.endpoint, "-store", c.store)
	waitHealthy(t, c.ctx, "same authority after sticky restart", c.client, c.east, c.eastProcess)

	var recovered authority.Record
	waitFor(t, c.ctx, "same-node recovery outside its authority geometry settles the overdue timer", func(ctx context.Context) error {
		record, placement, err := store.GetActivePlacement(ctx, initial.Entity)
		if err != nil {
			return err
		}
		if record.Authority.Incarnation == initial.Incarnation || record.State.Position.X != -22 || len(record.Timers) != 0 ||
			string(record.State.Components["arrival"].Data) != "settled-once" {
			return fmt.Errorf("recovery or overdue settlement pending: %+v", record)
		}
		if record.Authority.Node != initial.Node || record.Authority.Cell != initial.Cell ||
			record.Authority.Epoch != initial.Epoch+1 || record.Fencing == original.Fencing || placement.Cell != "west" ||
			record.State.Version != preRestart.State.Version+1 || record.State.ViewVersion != preRestart.State.ViewVersion+1 ||
			placement.GeometryVersion != topology.EffectiveGeometryVersion() {
			t.Fatalf("restart changed independent placement or executed the timer more than once: %+v %+v", record, placement)
		}
		recovered = record
		return nil
	})
	incompatible := c.config
	incompatible.DurableStickyOwnership = false
	raw, err := json.Marshal(incompatible)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(c.work, "mesh-without-sticky-ownership.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Run("coupled_worker", func(t *testing.T) {
		requireWorkerRejectsMode(t, c, store, path, c.world, "namespace placement write mode changed", recovered)
	})
	t.Run("pre_bridge_worker", func(t *testing.T) {
		binary := os.Getenv("DWE_TEST_PRE_STICKY_WORLDD")
		if binary == "" {
			t.Skip("set DWE_TEST_PRE_STICKY_WORLDD to a pre-sticky worldd binary")
		}
		requireWorkerRejectsMode(t, c, store, path, binary, "invalid stored topology", recovered)
	})
	observe(first, -22)
	observe(second, -22)
	west, err := store.Member(c.ctx, "west")
	if err != nil {
		t.Fatal(err)
	}
	supplier := mesh.Identity{Node: recovered.Authority.Node, Incarnation: recovered.Authority.Incarnation}
	requester := mesh.Identity{Node: west.Node, Incarnation: west.Incarnation}
	lease := tap.onlyLeaseForNPC(t, recovered.Authority, requester, supplier, -22)

	// Retried pre-restart business ID resolves its existing receipt. A fresh
	// command routed to the old incarnation has no write permission.
	requireAuthority(t, c.awaitCommand(c.west, move), initial.Entity, initial.Node, recovered.Authority.Epoch)
	stale := mesh.RoutedCommandV2{Authority: initial, Fencing: original.Fencing,
		Request: haCommand(initial.Entity, "stale-sticky-writer", "forbidden", "stale")}
	if err := mesh.Call(c.ctx, c.client, c.east, "/internal/v2/command", c.config.Secret, stale, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("command from old incarnation did not fail closed: %v", err)
	}
	old := mesh.Identity{Node: initial.Node, Incarnation: initial.Incarnation}
	if _, err := store.Commit(c.ctx, old, original, authority.Update{State: original.State}); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("old store writer was not fenced: %v", err)
	}

	next := moveRequest("sticky-live-delta", initial.Entity, -23)
	requireAuthority(t, c.awaitCommand(c.west, next), initial.Entity, initial.Node, recovered.Authority.Epoch)
	observe(second, -23)
	waitFor(t, c.ctx, "same remote authority supplier lease carries a physical delta", func(ctx context.Context) error {
		if sawNativeBoundaryChange(tap, lease, supplier, topology.Version, initial.Entity, -23, false) {
			return nil
		}
		return fmt.Errorf("east supplier has not published the local-to-west position delta")
	})
	// Reusing the previous supplier cursor must reset instead of interpreting
	// the new supplier incarnation's sequence numbers as an old continuation.
	frameRequest.Generation, frameRequest.After = firstFrame.Generation, firstFrame.Sequence
	var restartedFrame mesh.ReplicaFrame
	if err := mesh.Call(c.ctx, c.client, c.east, "/internal/v1/replica", c.config.Secret, frameRequest, &restartedFrame); err != nil {
		t.Fatal(err)
	}
	requireStickyFrame(t, restartedFrame, recovered.Authority, -23, true)
	final := c.topology(c.east)
	if !final.StickyOwnership || final.Version != topology.Version ||
		final.EffectiveGeometryVersion() != topology.EffectiveGeometryVersion() || !slices.Equal(final.Assignments, topology.Assignments) {
		t.Fatalf("topology changed during sticky movement or restart: before=%+v after=%+v", topology, final)
	}
}

func requireStickyFrame(t *testing.T, frame mesh.ReplicaFrame, owner mesh.Authority, x float64, reset bool) {
	t.Helper()
	if frame.Generation != owner.Incarnation || frame.Reset != reset || len(frame.Changes) != 1 {
		t.Fatalf("unexpected supplier generation, reset, or number of changes: %+v", frame)
	}
	change := frame.Changes[0]
	if change.ID != owner.Entity || change.Replica == nil || change.Replica.Owner != owner.Cell ||
		change.Replica.Epoch != owner.Epoch || change.Replica.View.Position != (foundation.Vec2{X: x}) ||
		change.Replica.View.Components["private"] != nil {
		t.Fatalf("physical selection did not preserve the real authority's public projection: %+v", change)
	}
}
