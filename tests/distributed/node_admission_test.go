package distributed_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"syscall"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeDynamicWorkerAddSplitDrainAndRetire(t *testing.T) {
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.AdminToken = "tests-distinct-admin"
	})
	store := geometryAuthorityStore(c)
	request := mesh.NodeAddRequest{Node: "extra-worker", Cell: "middle", Zone: "zone-c"}
	retire := mesh.NodeRetireRequest{Node: request.Node}
	address := authorityAddresses(t, 1)[0]
	endpoint := "http://" + address
	newProcess := func(name string) *serviceProcess {
		return startService(t, c.work, name, c.world, "-mesh", c.configPath,
			"-node", string(request.Node), "-listen", address, "-advertise", endpoint,
			"-directory", c.directory, "-store", c.store)
	}
	expectRejectedStart := func(name string) {
		t.Helper()
		process := newProcess(name)
		select {
		case <-process.done:
			if process.waitErr == nil {
				t.Fatalf("%s exited successfully without a valid admission", name)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s became a process without a valid admission", name)
		}
	}
	expectRejectedStart("dynamic-before-add")
	for _, operation := range []struct {
		path string
		body any
	}{{mesh.NodeAddPath, request}, {mesh.NodeRetirePath, retire}} {
		if err := c.call(c.ctx, c.west, operation.path, operation.body, nil); !httpStatus(err, http.StatusUnauthorized) {
			t.Fatalf("client token accepted for %s: %v", operation.path, err)
		}
	}
	for attempt := 0; attempt < 2; attempt++ {
		var admitted mesh.NodeAdmission
		if err := c.adminCall(c.ctx, c.west, mesh.NodeAddPath, request, &admitted); err != nil ||
			admitted.NodeAddRequest != request || admitted.Retired {
			t.Fatalf("add/replay response: %+v %v", admitted, err)
		}
	}
	changed := request
	changed.Cell = "west"
	if err := c.adminCall(c.ctx, c.east, mesh.NodeAddPath, changed, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("accepted a conflicting dynamic reservation: %v", err)
	}

	process := newProcess("dynamic-worker")
	waitHealthy(t, c.ctx, "dynamically admitted worker", c.client, endpoint, process)
	readyStatus := func(ctx context.Context) (int, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/readyz", nil)
		if err != nil {
			return 0, err
		}
		response, err := c.client.Do(req)
		if err != nil {
			return 0, err
		}
		response.Body.Close()
		return response.StatusCode, nil
	}
	if status, err := readyStatus(c.ctx); err != nil || status != http.StatusServiceUnavailable {
		t.Fatalf("unassigned dynamic worker readiness = %d, %v", status, err)
	}
	member, err := store.Member(c.ctx, request.Node)
	if err != nil || member.Cell != request.Cell || member.Endpoint != endpoint {
		t.Fatalf("wrong durable membership: %+v %v", member, err)
	}
	spawn := c.spawn(c.west, "dynamic-owner-transfer", -4)
	original := failoverRecord(t, c.ctx, store, spawn.Entity)
	initial := c.topology(c.west)
	split := mesh.TopologyPlan{ID: "dynamic-split", ExpectedVersion: initial.Version, Assignments: slices.Clone(initial.Assignments)}
	for i, assignment := range split.Assignments {
		if assignment.Cell != "west" {
			continue
		}
		assignment.Node, assignment.Cell, assignment.Zone = request.Node, request.Cell, request.Zone
		assignment.Bounds.Min.X = -8
		split.Assignments[i].Bounds.Max.X = -8
		split.Assignments = append(split.Assignments, assignment)
		break
	}
	wrongZone := split
	wrongZone.Assignments = slices.Clone(split.Assignments)
	wrongZone.Assignments[len(wrongZone.Assignments)-1].Zone = "another-zone"
	if err := c.adminCall(c.ctx, c.east, "/v3/topology", wrongZone, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("published a dynamic assignment with the wrong zone: %v", err)
	}
	wrongCell := split
	wrongCell.Assignments = slices.Clone(split.Assignments)
	wrongCell.Assignments[len(wrongCell.Assignments)-1].Cell = "mismatch"
	if err := c.adminCall(c.ctx, c.east, "/v3/topology", wrongCell, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("published a dynamic assignment with the wrong cell: %v", err)
	}
	placed := c.applyPlan(c.east, split)
	if placed.Version != initial.Version+1 || len(placed.Assignments) != 3 {
		t.Fatalf("dynamic split did not publish three independent workers: %+v", placed)
	}
	waitFor(t, c.ctx, "assigned dynamic worker becomes ready", func(ctx context.Context) error {
		status, err := readyStatus(ctx)
		if err != nil || status != http.StatusOK {
			return fmt.Errorf("assigned readiness = %d: %v", status, err)
		}
		return nil
	})
	c.awaitTopologyViews(endpoint, map[foundation.EntityID]float64{spawn.Entity: -4})
	active := failoverRecord(t, c.ctx, store, spawn.Entity)
	requireAuthority(t, active.Authority, spawn.Entity, request.Node, original.Authority.Epoch+1)
	if active.Fencing == original.Fencing || active.Authority.Cell != request.Cell {
		t.Fatalf("dynamic split retained prior authority: %+v", active.Authority)
	}
	if err := c.adminCall(c.ctx, c.west, mesh.NodeRetirePath, retire, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("retired an active dynamic worker: %v", err)
	}

	process.stop()
	process = newProcess("dynamic-worker-restarted")
	waitHealthy(t, c.ctx, "restarted dynamic worker", c.client, endpoint, process)
	var recovered authority.Record
	waitFor(t, c.ctx, "dynamic worker recovers after restart without config change", func(ctx context.Context) error {
		row, err := store.GetActive(ctx, spawn.Entity)
		if err != nil || row.Authority.Node != request.Node || row.Authority.Incarnation == member.Incarnation ||
			row.Authority.Epoch != active.Authority.Epoch+1 || row.Fencing == active.Fencing {
			return fmt.Errorf("dynamic authority after restart: %+v %v", row.Authority, err)
		}
		recovered = row
		return nil
	})
	assertTimerHandoffWriterFenced(t, c.ctx, store, active)

	drain := mesh.TopologyPlan{ID: "dynamic-drain", ExpectedVersion: placed.Version, Assignments: initial.Assignments}
	drained := c.applyPlan(c.west, drain)
	returned := failoverRecord(t, c.ctx, store, spawn.Entity)
	requireAuthority(t, returned.Authority, spawn.Entity, "west", recovered.Authority.Epoch+1)
	if returned.Fencing == recovered.Fencing {
		t.Fatal("drain retained the old worker fence")
	}
	if err := c.adminCall(c.ctx, c.west, mesh.NodeRetirePath, retire, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("retired a drained worker before detachment: %v", err)
	}
	detachNativeWorker(t, process)
	if _, err := store.Member(c.ctx, request.Node); !errors.Is(err, authority.ErrNoMember) {
		t.Fatalf("graceful shutdown did not detach the dynamic worker: %v", err)
	}
	for attempt := 0; attempt < 2; attempt++ {
		var retired mesh.NodeAdmission
		if err := c.adminCall(c.ctx, c.east, mesh.NodeRetirePath, retire, &retired); err != nil ||
			!retired.Retired || retired.NodeAddRequest != request {
			t.Fatalf("retirement replay: %+v %v", retired, err)
		}
	}
	expectRejectedStart("dynamic-after-retirement")
	if err := c.adminCall(c.ctx, c.east, mesh.NodeAddPath, request, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("reused retired dynamic NodeID: %v", err)
	}
	if reported := c.applyPlan(c.east, split); reported.Version != placed.Version || c.topology(c.east).Version != drained.Version {
		t.Fatalf("historical layout replay invalid after retirement: %+v", reported)
	}
	c.awaitTopologyViews(c.east, map[foundation.EntityID]float64{spawn.Entity: -4})
	t.Logf("one unchanged startup config admitted an extra process, split and drained its placement, then permanently retired %q", request.Node)
}

func TestNativeConfiguredWorkerRetirementPreservesHistoricalZone(t *testing.T) {
	const node foundation.NodeID = "west-spare"
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.AdminToken = "tests-distinct-admin"
		config.Standby = []mesh.Standby{{Node: node, Cell: "west", Zone: "configured-zone"}}
	})
	store := geometryAuthorityStore(c)
	request := mesh.NodeRetireRequest{Node: node}
	if err := c.adminCall(c.ctx, c.east, mesh.NodeRetirePath, mesh.NodeRetireRequest{Node: "unknown"}, nil); !httpStatus(err, http.StatusNotFound) {
		t.Fatalf("undiscovered NodeID could retire: %v", err)
	}
	add := mesh.NodeAddRequest{Node: node, Cell: "west", Zone: "configured-zone"}
	if err := c.adminCall(c.ctx, c.east, mesh.NodeAddPath, add, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("preconfigured NodeID accepted through Add: %v", err)
	}
	address := authorityAddresses(t, 1)[0]
	endpoint := "http://" + address
	startSpare := func(processName string) *serviceProcess {
		return startService(t, c.work, processName, c.world, "-mesh", c.configPath, "-node", string(node),
			"-listen", address, "-advertise", endpoint, "-directory", c.directory, "-store", c.store)
	}
	spare := startSpare("configured-standby")
	waitHealthy(t, c.ctx, "configured standby", c.client, endpoint, spare)
	initial := c.topology(c.east)
	priorPlan := mesh.TopologyPlan{ID: "legacy-static-zone-override", ExpectedVersion: initial.Version, Assignments: slices.Clone(initial.Assignments)}
	for i, assignment := range priorPlan.Assignments {
		if assignment.Cell == "west" {
			priorPlan.Assignments[i].Node, priorPlan.Assignments[i].Zone = node, "legacy-plan-zone"
		}
	}
	prior := c.applyPlan(c.east, priorPlan)
	drain := c.applyPlan(c.east, mesh.TopologyPlan{ID: "drain-configured-standby", ExpectedVersion: prior.Version, Assignments: initial.Assignments})
	if err := c.adminCall(c.ctx, c.east, mesh.NodeRetirePath, request, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("attached inactive static worker retired: %v", err)
	}
	detachNativeWorker(t, spare)
	if _, err := store.Member(c.ctx, node); !errors.Is(err, authority.ErrNoMember) {
		t.Fatalf("static worker did not detach: %v", err)
	}
	var retired mesh.NodeAdmission
	if err := c.adminCall(c.ctx, c.east, mesh.NodeRetirePath, request, &retired); err != nil ||
		!retired.Retired || retired.NodeAddRequest != add {
		t.Fatalf("static retirement did not use trusted configured placement: %+v %v", retired, err)
	}
	spare = startSpare("retired-configured-standby")
	select {
	case <-spare.done:
		if spare.waitErr == nil {
			t.Fatal("preconfigured retired worker exited successfully")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("preconfigured retired worker started again")
	}
	// The persisted retirement also preserves replay from a Worker whose
	// current configuration has dropped the retired static standby.
	c.eastProcess.stop()
	c.config.Standby = nil
	raw, err := json.Marshal(c.config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(c.configPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	c.eastProcess = c.startWorker("admin-without-retired-standby", "east")
	replayed := c.applyPlan(c.east, priorPlan)
	if replayed.Version != prior.Version || !slices.Equal(replayed.Assignments, prior.Assignments) || c.topology(c.east).Version != drain.Version {
		t.Fatalf("retirement changed historic static Zone or active topology: %+v", replayed)
	}
}

func detachNativeWorker(t *testing.T, process *serviceProcess) {
	t.Helper()
	if err := process.command.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case <-process.done:
		if process.waitErr != nil {
			t.Fatalf("graceful worker shutdown failed: %v", process.waitErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not shut down")
	}
}
