package distributed_test

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"

	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeChunkSimulationOwnershipFollowsGeometryAndReassignment(t *testing.T) {
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.AdminToken = "test-chunk-simulation-admin"
		config.Standby = []mesh.Standby{{Node: "west-next", Cell: "west"}}
	})
	nextWest := c.startStandby("west-next")
	id := world.ChunkID{World: c.config.World, Space: c.config.Space}
	query := mesh.ChunkReadRequest{ID: id}
	read := func(endpoint string) mesh.ChunkSimulationState {
		t.Helper()
		return readChunkSimulation(t, c, endpoint, id)
	}
	req := func(state mesh.ChunkSimulationState, data string) mesh.ChunkSimulationWriteRequest {
		return mesh.ChunkSimulationWriteRequest{ID: id, Binding: state.Binding, Expected: state.Version, Data: []byte(data)}
	}
	write := func(endpoint string, request mesh.ChunkSimulationWriteRequest) (mesh.ChunkWriteResponse, error) {
		return writeChunkSimulation(c, endpoint, request)
	}
	writeNext := func(endpoint string, current mesh.ChunkSimulationState, data string) {
		t.Helper()
		if result, err := write(endpoint, req(current, data)); err != nil || result.Version != current.Version+1 {
			t.Fatalf("update simulation at %s: %+v %v", endpoint, result, err)
		}
	}
	reject := func(endpoint string, state mesh.ChunkSimulationState) {
		t.Helper()
		if result, err := write(endpoint, req(state, "stale change")); !httpStatus(err, http.StatusConflict) {
			t.Fatalf("stale Chunk binding accepted at %s: %+v %v", endpoint, result, err)
		}
	}

	initial := read(c.east)
	if initial.Version != 0 || initial.Binding.Cell != "east" || initial.Binding.Worker.Node != "east" {
		t.Fatalf("initial east binding: %+v", initial)
	}
	for _, token := range []string{c.config.ClientToken, c.config.AdminToken} {
		if err := mesh.Call(c.ctx, c.client, c.east, mesh.ChunkSimulationReadPath, token, query, nil); !httpStatus(err, http.StatusUnauthorized) {
			t.Fatalf("non-peer credentials read simulation: %v", err)
		}
		if err := mesh.Call(c.ctx, c.client, c.east, mesh.ChunkSimulationWritePath, token, req(initial, "unauthorized"), nil); !httpStatus(err, http.StatusUnauthorized) {
			t.Fatalf("non-peer credentials wrote simulation: %v", err)
		}
	}
	if err := mesh.Call(c.ctx, c.client, c.west, mesh.ChunkSimulationReadPath, c.config.Secret, query, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("nonowner issued a simulation binding: %v", err)
	}

	type creation struct {
		result mesh.ChunkWriteResponse
		err    error
	}
	race := make(chan creation, 2)
	for range 2 {
		go func() {
			result, err := write(c.east, req(initial, "origin"))
			race <- creation{result: result, err: err}
		}()
	}
	created, conflicts := 0, 0
	for range 2 {
		got := <-race
		if got.err == nil && got.result.Version == 1 {
			created++
		} else if httpStatus(got.err, http.StatusConflict) {
			conflicts++
		} else {
			t.Fatalf("concurrent create: %+v", got)
		}
	}
	if created != 1 || conflicts != 1 {
		t.Fatalf("initial simulation was created more than once: created=%d conflicts=%d", created, conflicts)
	}
	if err := c.call(c.ctx, c.east, mesh.ChunkReadPath, query, nil); !httpStatus(err, http.StatusNotFound) {
		t.Fatalf("creating simulation state also created a map payload: %v", err)
	}
	mapData := []byte("stable terrain")
	var mapWrite mesh.ChunkWriteResponse
	if err := c.adminCall(c.ctx, c.east, mesh.ChunkWritePath, mesh.ChunkWriteRequest{ID: id, Data: mapData}, &mapWrite); mapWrite.Version != 1 || err != nil {
		t.Fatalf("independent map creation: %+v %v", mapWrite, err)
	}

	top := c.topology(c.east)
	move, _ := chunkBoundaryPlan(t, top, "chunk-simulation-boundary", 8, c.config.ChunkSize)
	afterMove := c.applyPlan(c.east, move)
	west := read(c.west)
	if west.Binding.Cell != "west" || west.Binding.Worker.Node != "west" || west.Binding.TopologyVersion != afterMove.Version ||
		west.Version != 1 || string(west.Data) != "origin" {
		t.Fatalf("boundary change lost stable Chunk simulation state: %+v", west)
	}
	reject(c.east, west)
	reject(c.west, initial)
	writeNext(c.west, west, "moved west")

	c.westProcess.stop()
	c.storeProcess.stop()
	c.storeProcess = c.startEtcd("chunk-simulation-store-restarted")
	c.westProcess = c.startWorker("chunk-simulation-west-restarted", "west")
	recovered := read(c.west)
	if recovered.Version != 2 || string(recovered.Data) != "moved west" || recovered.Binding.Worker.Node != "west" ||
		recovered.Binding.Worker.Incarnation == west.Binding.Worker.Incarnation || recovered.Binding.MemberRevision == west.Binding.MemberRevision {
		t.Fatalf("same-NodeID recovery lost state or reused the old member generation: %+v", recovered)
	}
	stale := recovered
	stale.Binding = west.Binding
	reject(c.west, stale)
	store := geometryAuthorityStore(c)
	if _, err := store.WriteChunkSimulation(c.ctx, c.config, west.Binding.Worker, req(recovered, "retired writer")); !errors.Is(err, authority.ErrNoMember) {
		t.Fatalf("retired instance could submit even with the latest version and binding: %v", err)
	}
	writeNext(c.west, recovered, "reopened")

	reassign := mesh.TopologyPlan{ID: "chunk-simulation-reassign", ExpectedVersion: afterMove.Version, Assignments: slices.Clone(afterMove.Assignments)}
	for i := range reassign.Assignments {
		if reassign.Assignments[i].Cell == "west" {
			reassign.Assignments[i].Node = "west-next"
		}
	}
	afterReassign := c.applyPlan(c.east, reassign)
	replacement := read(nextWest)
	if replacement.Version != 3 || string(replacement.Data) != "reopened" || replacement.Binding.Cell != "west" ||
		replacement.Binding.Worker.Node != "west-next" || replacement.Binding.TopologyVersion != afterReassign.Version {
		t.Fatalf("same-Cell replacement did not inherit simulation state: %+v", replacement)
	}
	reject(c.west, replacement)
	writeNext(nextWest, replacement, "replacement")
	if final := read(nextWest); final.Version != 4 || string(final.Data) != "replacement" {
		t.Fatalf("new instance failed to continue the same Chunk version sequence: %+v", final)
	}

	for _, endpoint := range []string{c.east, nextWest} {
		var terrain mesh.ChunkReadResponse
		if err := c.call(c.ctx, endpoint, mesh.ChunkReadPath, query, &terrain); err != nil || terrain.ID != id || terrain.Version != 1 ||
			!slices.Equal(terrain.Data, mapData) {
			t.Fatalf("map payload changed with simulation ownership: %+v %v", terrain, err)
		}
	}
}

func TestNativeChunkSimulationCheckpointRestore(t *testing.T) {
	etcdctl, err := exec.LookPath("etcdctl")
	if err != nil {
		t.Skip("etcdctl is required to save a real etcd snapshot")
	}
	etcdutl, err := exec.LookPath("etcdutl")
	if err != nil {
		t.Skip("etcdutl is required to restore a real etcd snapshot")
	}
	c := startAuthorityCluster(t)
	checkpoint := func(args ...string) {
		t.Helper()
		command := exec.CommandContext(c.ctx, "../../tools/checkpoint.sh", args...)
		command.Env = append(os.Environ(), "ETCDCTL="+etcdctl, "ETCDUTL="+etcdutl)
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("checkpoint %s: %v\n%s", args[0], err, output)
		}
	}
	snapshotIdentity := func() authoritykv.IdentifiedSnapshot {
		t.Helper()
		store, err := authoritykv.NewEtcd([]string{c.store}, c.client)
		if err != nil {
			t.Fatal(err)
		}
		sample, err := store.GetManyWithIdentity(c.ctx, []string{"unused/chunk-simulation-checkpoint-probe"})
		if err != nil || sample.ClusterID == 0 || sample.Revision <= 0 {
			t.Fatalf("invalid etcd snapshot identity: %+v %v", sample, err)
		}
		return sample
	}
	id := world.ChunkID{World: c.config.World, Space: c.config.Space}
	advance := func(state mesh.ChunkSimulationState, data string) mesh.ChunkSimulationState {
		t.Helper()
		request := mesh.ChunkSimulationWriteRequest{ID: id, Binding: state.Binding, Expected: state.Version, Data: []byte(data)}
		wrote, err := writeChunkSimulation(c, c.east, request)
		if err != nil || wrote.Version != state.Version+1 {
			t.Fatalf("failed Chunk checkpoint update: %+v %v", wrote, err)
		}
		next := readChunkSimulation(t, c, c.east, id)
		if next.Version != wrote.Version || string(next.Data) != data {
			t.Fatalf("unexpected Chunk payload after acknowledged write: %+v", next)
		}
		return next
	}
	initial := readChunkSimulation(t, c, c.east, id)
	first := advance(initial, "initial simulation")
	beforeCut := advance(first, "simulation at the checkpoint")
	source := snapshotIdentity()
	backup := filepath.Join(c.work, "chunk-simulation-checkpoint")
	checkpoint("save", c.store, backup)
	var cut struct {
		Revision int64 `json:"revision"`
	}
	status, err := os.ReadFile(filepath.Join(backup, "status.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(status, &cut); err != nil {
		t.Fatal(err)
	}
	afterCut := advance(beforeCut, "acknowledged on the source after the checkpoint")
	latest := snapshotIdentity()
	if source.Revision > cut.Revision || cut.Revision >= latest.Revision || source.ClusterID != latest.ClusterID {
		t.Fatalf("invalid checkpoint cut: pre-save=%+v cut=%+v after-write=%+v", source, cut, latest)
	}

	// Reserve distinct endpoints while the source is still running, then isolate its writers.
	addresses := authorityAddresses(t, 2)
	c.westProcess.stop()
	c.eastProcess.stop()
	c.dirProcess.stop()
	c.storeProcess.stop()
	c.store, c.storePeer = "http://"+addresses[0], "http://"+addresses[1]
	restoreDir := filepath.Join(c.work, "chunk-simulation-restored-etcd")
	checkpoint("restore", filepath.Join(backup, "snapshot.db"), restoreDir, "authority", c.storePeer,
		"authority="+c.storePeer, "chunk-simulation-restore", "--bump-revision", "1000000")
	c.storeProcess = c.startEtcdInDirectory("chunk-simulation-restored-storage", restoreDir)
	restoredIdentity := snapshotIdentity()
	if restoredIdentity.ClusterID == source.ClusterID || restoredIdentity.Revision <= latest.Revision {
		t.Fatalf("restore failed to create a distinct revision-bumped cluster: source=%+v restore=%+v", latest, restoredIdentity)
	}
	c.dirProcess = c.startCoordinator("chunk-simulation-restored-coordinator")
	c.eastProcess = c.startWorker("chunk-simulation-restored-east", "east")
	restored := readChunkSimulation(t, c, c.east, id)
	if restored.Version != beforeCut.Version || !slices.Equal(restored.Data, beforeCut.Data) ||
		restored.Binding.Cell != beforeCut.Binding.Cell || restored.Binding.Worker.Node != beforeCut.Binding.Worker.Node ||
		restored.Binding.Worker.Incarnation == beforeCut.Binding.Worker.Incarnation ||
		restored.Binding.MemberRevision <= beforeCut.Binding.MemberRevision {
		t.Fatalf("restore lost the checkpoint state or reused the source Worker binding: %+v", restored)
	}
	stale := mesh.ChunkSimulationWriteRequest{ID: id, Binding: beforeCut.Binding, Expected: restored.Version, Data: []byte("stale")}
	var rejected *mesh.HTTPError
	if _, err := writeChunkSimulation(c, c.east, stale); !errors.As(err, &rejected) ||
		rejected.Status != http.StatusConflict || rejected.Code != "stale_authority" {
		t.Fatalf("checkpoint's retired binding accepted by the restored Worker: %v", err)
	}
	continued := advance(restored, "committed by the restored Worker")
	if continued.Version != afterCut.Version || slices.Equal(continued.Data, afterCut.Data) {
		t.Fatalf("the restored timeline did not replace the original post-checkpoint update: %+v", continued)
	}
	t.Logf("Chunk checkpoint revision=%d source cluster=%d restored cluster=%d; restored simulation version=%d; fresh Worker committed version=%d",
		cut.Revision, source.ClusterID, restoredIdentity.ClusterID, restored.Version, continued.Version)
}

func readChunkSimulation(t *testing.T, c *authorityCluster, endpoint string, id world.ChunkID) mesh.ChunkSimulationState {
	t.Helper()
	var state mesh.ChunkSimulationState
	if err := mesh.Call(c.ctx, c.client, endpoint, mesh.ChunkSimulationReadPath, c.config.Secret, mesh.ChunkReadRequest{ID: id}, &state); err != nil || state.ID != id {
		t.Fatalf("read simulation at %s: %+v %v", endpoint, state, err)
	}
	return state
}

func writeChunkSimulation(c *authorityCluster, endpoint string, request mesh.ChunkSimulationWriteRequest) (mesh.ChunkWriteResponse, error) {
	var result mesh.ChunkWriteResponse
	err := mesh.Call(c.ctx, c.client, endpoint, mesh.ChunkSimulationWritePath, c.config.Secret, request, &result)
	return result, err
}
