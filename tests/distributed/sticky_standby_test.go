package distributed_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeStickyStandbyTakesOverRemotePositionAndSLGTimer(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires POSIX process suspension")
	}
	if _, err := exec.LookPath("kill"); err != nil {
		t.Skip("requires the process signal utility")
	}
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		configureLeaseFailover(config)
		config.DurableStickyOwnership = true
		config.SimulationMode = simulation.EventDriven
		config.ScopedWorkIndex, config.RevisionedWorkIndex = true, true
		config.EventWorkMarkerDelta, config.EventWorkMarkerWatch = true, true
		config.EventTimerWorkCache, config.EventSettledWorkCache = true, true
		config.EventDeadlineWorkIndex = true
	})
	kv, store := failoverStore(t, c.config, []string{c.store})
	spare := c.startStandby("spare-west")
	original := c.spawn(c.west, "sticky-standby-army", -8)
	survivor := c.spawn(c.east, "sticky-survivor", 8)
	move := moveRequest("sticky-standby-cross", original.Entity, 8)
	requireAuthority(t, c.awaitCommand(c.east, move), original.Entity, "west", original.Epoch)
	requireAuthority(t, c.awaitCommand(c.west, moveRequest("sticky-survivor-cross", survivor.Entity, -8)),
		survivor.Entity, "east", survivor.Epoch)
	visible := c.awaitView(c.east, authorityRegion(8), original.Entity, 8, "", "")
	survivorBefore := failoverRecord(t, c.ctx, store, survivor.Entity)
	bootstrap, err := store.TopologyState(c.ctx)
	if err != nil || !bootstrap.Topology.StickyOwnership {
		t.Fatalf("read sticky initial topology: %+v %v", bootstrap, err)
	}
	namespace := authority.Namespace(c.config.World, c.config.Space)
	markerKey := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(namespace)) + "/placement-mode"
	marker, found, err := kv.Get(c.ctx, markerKey)
	if err != nil || !found || marker.Revision != bootstrap.Revision {
		t.Fatalf("mode and initial layout were published independently: %+v %+v %v", marker, bootstrap, err)
	}
	old := mesh.Identity{Node: original.Node, Incarnation: original.Incarnation}

	// The healthy direction cannot be reassigned while its lease renews.
	waitForTime(t, c.ctx, time.Now().Add(testedMemberLease+time.Second))
	live, err := store.TopologyState(c.ctx)
	if err != nil || live.Revision != bootstrap.Revision {
		t.Fatalf("standby displaced a live lease: %+v %v", live, err)
	}
	if err := store.CheckMember(c.ctx, old); err != nil {
		t.Fatalf("source lost renewal before suspension: %v", err)
	}
	timer := mesh.TimerRequest{ID: "sticky-standby-timer", At: time.Now().UTC().Add(2 * testedMemberLease),
		Command: entity.Command{Target: original.Entity, Kind: entity.MoveAndSetComponent,
			Vector: foundation.Vec2{X: 12}, Key: "arrival", Component: entity.Component{Public: true, Data: []byte("reached")}}}
	if err := c.call(c.ctx, c.east, "/v2/timer", timer, nil); err != nil {
		t.Fatal(err)
	}
	before := failoverRecord(t, c.ctx, store, original.Entity)
	if len(before.Timers) != 1 {
		t.Fatalf("SLG timer was not durable before source suspension: %+v", before.Timers)
	}
	signal := func(name string) {
		t.Helper()
		pid := strconv.Itoa(c.westProcess.command.Process.Pid)
		command := exec.CommandContext(c.ctx, "kill", "-"+name, pid)
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("signal isolated Worker: %v %s", err, output)
		}
	}
	signal("STOP")
	var promoted authority.Record
	waitFor(t, c.ctx, "standby publishes authority for the remote-position entity", func(ctx context.Context) error {
		row, placement, err := store.GetActivePlacement(ctx, original.Entity)
		if err != nil {
			return err
		}
		if row.Authority.Node != "spare-west" || row.Authority.Endpoint != spare || row.Authority.Cell != "west" ||
			row.Authority.Epoch != before.Authority.Epoch+1 || row.Fencing == before.Fencing ||
			placement.Cell != "east" || placement.GeometryVersion != bootstrap.Topology.EffectiveGeometryVersion() {
			return fmt.Errorf("waiting for current standby and unchanged placement: %+v %+v", row.Authority, placement)
		}
		promoted = row
		return nil
	})
	if err := store.CheckMember(c.ctx, old); !errors.Is(err, authority.ErrNoMember) {
		t.Fatalf("standby published while original process was leased: %v", err)
	}
	verifySLGWorkerReady(t, c.ctx, c.client, spare)
	published, err := store.TopologyState(c.ctx)
	if err != nil || published.Topology.Version != bootstrap.Topology.Version+1 ||
		published.Revision <= bootstrap.Revision || published.Topology.Bounds != bootstrap.Topology.Bounds ||
		published.Topology.EffectiveGeometryVersion() != bootstrap.Topology.EffectiveGeometryVersion() {
		t.Fatalf("owner-only recovery changed the geometry: %+v %v", published, err)
	}
	for i, oldAssignment := range bootstrap.Topology.Assignments {
		assignment := published.Topology.Assignments[i]
		if assignment.Cell != oldAssignment.Cell || assignment.Bounds != oldAssignment.Bounds ||
			(assignment.Cell == "east" && assignment != oldAssignment) {
			t.Fatalf("unexpected route and geometry change: old=%+v current=%+v", oldAssignment, assignment)
		}
	}
	currentMarker, found, err := kv.Get(c.ctx, markerKey)
	if err != nil || !found || currentMarker.Revision != marker.Revision || !bytes.Equal(currentMarker.Data, marker.Data) {
		t.Fatalf("routing publication changed placement-mode marker: %+v %v", currentMarker, err)
	}
	if row := failoverRecord(t, c.ctx, store, survivor.Entity); row.Revision != survivorBefore.Revision {
		t.Fatalf("spatially west entity owned by survivor was reassigned: %+v", row)
	}

	if _, err := store.Commit(c.ctx, old, before, authority.Update{State: before.State}); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("original sticky Worker retained its expired fence: %v", err)
	}
	signal("CONT")
	awaitWorkerLeaseExit(t, c.ctx, c.westProcess, filepath.Join(c.work, "west.log"))
	arrival := c.awaitView(c.east, authorityRegion(12), original.Entity, 12, "arrival", "reached")
	if arrival.Version != visible.Version+1 || arrival.Components["stale"] != nil {
		t.Fatalf("AOI did not observe one timer application: %+v", arrival)
	}
	after, placement, err := store.GetActivePlacement(c.ctx, original.Entity)
	if err != nil || after.Authority != promoted.Authority || placement.Cell != "east" || len(after.Timers) != 0 {
		t.Fatalf("timer did not settle on new sticky owner: %+v %+v %v", after, placement, err)
	}
	requireAuthority(t, c.awaitCommand(c.east, move), original.Entity, promoted.Authority.Node, promoted.Authority.Epoch)
	replayed := failoverRecord(t, c.ctx, store, original.Entity)
	if replayed.Revision != after.Revision || replayed.State.Position != after.State.Position {
		t.Fatalf("replaying the pre-fault command changed the settled row: %+v", replayed)
	}
	c.westProcess = c.startWorker("sticky-former-primary-restart", "west")
	fenced := mesh.RoutedCommandV2{Authority: original, Fencing: before.Fencing,
		Request: haCommand(original.Entity, "stale-sticky-standby-owner", "stale", "forbidden")}
	err = mesh.Call(c.ctx, c.client, c.west, "/internal/v2/command", c.config.Secret, fenced, nil)
	if !httpStatus(err, http.StatusConflict) {
		t.Fatalf("restarted original Worker accepted the prior route: %v", err)
	}
	if err := c.call(c.ctx, c.west, "/v1/spawn", entity.Spec{Kind: "stale-primary", Position: foundation.Vec2{X: -8}}, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("restarted initial primary became active under published standby route: %v", err)
	}
}
