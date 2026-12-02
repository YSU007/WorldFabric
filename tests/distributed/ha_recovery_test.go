package distributed_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestAuthorityEtcdQuorumRecovery(t *testing.T) {
	ha := startHACluster(t)
	initial := ha.spawn(ha.west, "quorum", -8)
	before := ha.awaitView(ha.east, authorityRegion(-8), initial.Entity, -8, "", "")
	primary := haCommand(initial.Entity, "pre-failover", "checkpoint", "acknowledged")
	requireAuthority(t, ha.awaitCommand(ha.east, primary), initial.Entity, "west", initial.Epoch)

	leader := ha.leader()
	leaderLoss := time.Now()
	ha.members[leader].process.stop()
	secondary := haCommand(initial.Entity, "post-failover", "while-quorate", "acknowledged")
	requireAuthority(t, ha.awaitCommand(ha.west, secondary), initial.Entity, "west", initial.Epoch)
	t.Logf("world command acknowledged after leader kill in %s", time.Since(leaderLoss))
	ha.awaitStatus(ha.west, "/readyz", http.StatusOK)
	ha.awaitView(ha.east, authorityRegion(-8), initial.Entity, -8, "while-quorate", "acknowledged")

	due := time.Now().UTC().Add(3 * time.Second)
	ha.scheduleArrival(initial.Entity, due)
	second := (leader + 1) % len(ha.members)
	ha.members[second].process.stop()
	blocked := haCommand(initial.Entity, "minority-attempt", "minority", "uncommitted")
	start := time.Now()
	if _, err := ha.command(ha.ctx, ha.west, blocked); !httpStatus(err, http.StatusServiceUnavailable) {
		t.Fatalf("write under minority returned %v, expected 503", err)
	}
	t.Logf("world command failed closed without an etcd majority in %s", time.Since(start))
	ha.awaitStatus(ha.west, "/readyz", http.StatusServiceUnavailable)
	ha.awaitStatus(ha.west, "/healthz", http.StatusOK)
	ha.westProcess.stop()
	waitForTime(t, ha.ctx, due)

	recovery := time.Now()
	ha.startMember(leader, "leader-restart")
	ha.startMember(second, "second-member-restart")
	ha.awaitQuorum()
	ha.westProcess = ha.startWorld("west-after-etcd-quorum", "west")
	recovered := ha.awaitRecoveredOwner(ha.east, primary, initial)
	view := ha.awaitView(ha.east, authorityRegion(-8), initial.Entity, -8, "arrival", "reached")
	t.Logf("recovered authority and overdue timer observed in %s", time.Since(recovery))
	ha.awaitStatus(ha.west, "/readyz", http.StatusOK)
	ha.awaitStatus(ha.east, "/readyz", http.StatusOK)
	if view.Version != before.Version+3 || string(view.Components["checkpoint"]) != "acknowledged" ||
		string(view.Components["while-quorate"]) != "acknowledged" || view.Components["minority"] != nil {
		t.Fatalf("unexpected recovered state: %+v", view)
	}
	ha.checkReceipt(secondary)
	// The rejected attempt neither wrote state nor reserved a receipt.
	retry := haCommand(initial.Entity, blocked.ID, "minority", "applied-after-recovery")
	requireAuthority(t, ha.awaitCommand(ha.west, retry), initial.Entity, "west", recovered.Epoch)
	got := ha.awaitView(ha.east, authorityRegion(-8), initial.Entity, -8, "minority", "applied-after-recovery")
	if got.Version != view.Version+1 {
		t.Fatalf("replay or timer updated the state twice: before=%d after=%d", view.Version, got.Version)
	}
}

func TestAuthorityEtcdSnapshotRestore(t *testing.T) {
	testAuthorityEtcdSnapshotRestore(t, false)
}

func TestAuthorityEtcdSnapshotRestoreWithVerifiedWorkRows(t *testing.T) {
	testAuthorityEtcdSnapshotRestore(t, true)
}

func testAuthorityEtcdSnapshotRestore(t *testing.T, verifiedWorkRows bool) {
	t.Helper()
	if testing.Short() {
		t.Skip("requires three local etcd members and external snapshot tools")
	}
	etcdutl, err := exec.LookPath("etcdutl")
	if err != nil {
		t.Skip("etcdutl is required to restore a real etcd snapshot")
	}
	ha := startHACluster(t, func(config *mesh.Config) {
		if verifiedWorkRows {
			config.ScopedWorkIndex = true
			config.RevisionedWorkIndex = true
			config.FusedWorkTickRead = true
			config.RevisionHintedWorkRead = true
		}
	})
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	worldctl := filepath.Join(ha.work, "worldctl")
	build := exec.CommandContext(ha.ctx, "go", "build", "-o", worldctl, "./cmd/worldctl")
	build.Dir = root
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build worldctl: %v\n%s", err, output)
	}
	runCheckpoint := func(args ...string) {
		t.Helper()
		command := exec.CommandContext(ha.ctx, filepath.Join(root, "tools", "checkpoint.sh"), args...)
		command.Env = append(os.Environ(), "ETCDCTL="+ha.etcdctl, "ETCDUTL="+etcdutl)
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("checkpoint %s: %v\n%s", args[0], err, output)
		}
	}
	clusterID := ha.snapshotClusterID()
	initial := ha.spawn(ha.west, "snapshot", -8)
	initialView := ha.awaitView(ha.east, authorityRegion(-8), initial.Entity, -8, "", "")
	movement := moveRequest("before-snapshot-handoff", initial.Entity, 8)
	migrated := ha.awaitCommand(ha.west, movement)
	requireAuthority(t, migrated, initial.Entity, "east", initial.Epoch+1)
	checkpoint := haCommand(initial.Entity, "snapshot-checkpoint", "checkpoint", "included")
	requireAuthority(t, ha.awaitCommand(ha.west, checkpoint), initial.Entity, "east", migrated.Epoch)

	chunkID := world.ChunkID{World: ha.config.World, Space: ha.config.Space}
	originalStore := ha.authorityStore()
	initialVersion, err := originalStore.WriteChunk(ha.ctx, ha.config, chunkID, 0, []byte("terrain at checkpoint"))
	if err != nil || initialVersion != 1 {
		t.Fatalf("could not write checkpoint terrain: %d %v", initialVersion, err)
	}

	// Keep the exact checkpoint and the live motion witness on separate entities.
	var velocityRequest, stopRequest mesh.CommandRequest
	var beforeBackup, afterBackup, restoredMotion authority.Record
	if verifiedWorkRows {
		mover := ha.spawn(ha.east, "snapshot-mover", 12)
		velocityRequest = mesh.CommandRequest{
			ID: "snapshot-mover-velocity",
			Command: entity.Command{Target: mover.Entity, Kind: entity.SetVelocity,
				Vector: foundation.Vec2{X: 0.125}},
		}
		stopRequest = mesh.CommandRequest{
			ID:      "snapshot-mover-stop-after-cut",
			Command: entity.Command{Target: mover.Entity, Kind: entity.SetVelocity},
		}
		ha.awaitCommand(ha.east, velocityRequest)
		ha.awaitSnapshotMotion(originalStore, mover.Entity, 0)
	}

	due := time.Now().UTC().Add(5 * time.Second)
	ha.scheduleArrival(initial.Entity, due)
	if verifiedWorkRows {
		beforeBackup = failoverRecord(t, ha.ctx, originalStore, velocityRequest.Command.Target)
	}
	backup := filepath.Join(ha.work, "checkpoint")
	snapshot := filepath.Join(backup, "snapshot.db")
	checkpointStatus := filepath.Join(backup, "status.json")
	saving := time.Now()
	runCheckpoint("save", ha.members[ha.leader()].clientURL, backup)
	if !time.Now().Before(due) {
		t.Fatal("snapshot did not finish before the timer deadline")
	}
	t.Logf("authority snapshot saved in %s", time.Since(saving))
	if verifiedWorkRows {
		afterBackup = failoverRecord(t, ha.ctx, originalStore, velocityRequest.Command.Target)
		ha.awaitCommand(ha.east, stopRequest)
		stopped := failoverRecord(t, ha.ctx, originalStore, velocityRequest.Command.Target)
		if stopped.State.Velocity != (foundation.Vec2{}) || stopped.Revision <= afterBackup.Revision {
			t.Fatalf("motion stop was not durably acknowledged after the cut: %+v", stopped)
		}
	}

	afterCut := haCommand(initial.Entity, "after-snapshot", "after-cut", "acknowledged-after-backup")
	requireAuthority(t, ha.awaitCommand(ha.east, afterCut), initial.Entity, "east", migrated.Epoch)
	ha.awaitView(ha.west, authorityRegion(8), initial.Entity, 8, "after-cut", "acknowledged-after-backup")

	if version, err := originalStore.WriteChunk(ha.ctx, ha.config, chunkID, initialVersion, []byte("after cut")); err != nil || version <= initialVersion {
		t.Fatalf("could not advance terrain after checkpoint: %d %v", version, err)
	}

	lost := ha.spawn(ha.west, "allocated-after-cut", -9)
	lostEffect := haCommand(lost.Entity, "after-snapshot-new-entity", "after-cut", "acknowledged-after-new-entity")
	requireAuthority(t, ha.awaitCommand(ha.west, lostEffect), lost.Entity, "west", lost.Epoch)
	selections := []mesh.CommandRequest{movement, checkpoint, afterCut, lostEffect}
	retained, missing := 2, 2
	if verifiedWorkRows {
		selections = append(selections, velocityRequest, stopRequest)
		retained++
		missing++
	}
	sourceReceipts := ha.readCheckpointReceipts(worldctl, "source-receipts.json", selections)

	// Allocate new peer and client ports while the old cluster is still bound.
	replacement := ha.reserveMembers("restore")
	ha.westProcess.stop()
	ha.eastProcess.stop()
	for _, member := range ha.members {
		member.process.stop()
	}
	ha.members = replacement
	waitForTime(t, ha.ctx, due)

	restoring := time.Now()
	for _, member := range ha.members {
		if _, err := os.Stat(member.dataDir); !os.IsNotExist(err) {
			t.Fatalf("restore target must be absent: %s: %v", member.dataDir, err)
		}
		args := []string{"restore", snapshot, member.dataDir, member.name, member.peerURL, ha.bootstrap(), ha.clusterToken()}
		if verifiedWorkRows {
			args = append(args, "--bump-revision", "1000000")
		}
		runCheckpoint(args...)
	}
	for i := range ha.members {
		ha.startMember(i, "restored")
	}
	ha.awaitQuorum()
	if restoredClusterID := ha.snapshotClusterID(); restoredClusterID == clusterID {
		t.Fatal("snapshot restore reused the old etcd cluster identity")
	}
	restoredReceipts := ha.readCheckpointReceipts(worldctl, "restored-receipts.json", selections)
	ha.checkCheckpointReceipts(root, checkpointStatus, sourceReceipts, restoredReceipts, retained, missing, verifiedWorkRows)
	store := ha.authorityStore()
	if _, err := store.Get(ha.ctx, lost.Entity); !errors.Is(err, authority.ErrNotFound) {
		t.Fatalf("entity created after the snapshot exists in the restored timeline: %v", err)
	}
	if verifiedWorkRows {
		// Neither Worker has attached to the restored cluster at this point.
		restoredMotion = failoverRecord(t, ha.ctx, store, velocityRequest.Command.Target)
		if restoredMotion.Authority != beforeBackup.Authority || restoredMotion.Fencing != beforeBackup.Fencing ||
			restoredMotion.State.Velocity != velocityRequest.Command.Vector ||
			restoredMotion.Revision < beforeBackup.Revision || restoredMotion.Revision > afterBackup.Revision ||
			restoredMotion.State.Version < beforeBackup.State.Version || restoredMotion.State.Version > afterBackup.State.Version ||
			restoredMotion.State.Position.X < beforeBackup.State.Position.X || restoredMotion.State.Position.X > afterBackup.State.Position.X {
			t.Fatalf("restored mover lies outside the snapshot cut: before=%+v restored=%+v after=%+v",
				beforeBackup, restoredMotion, afterBackup)
		}
	}
	ha.westProcess = ha.startWorld("west-restored", "west")
	ha.eastProcess = ha.startWorld("east-restored", "east")

	ha.awaitRecoveredOwner(ha.west, movement, migrated)
	if verifiedWorkRows {
		recovered := ha.awaitSnapshotMotion(store, restoredMotion.Authority.Entity, restoredMotion.State.Version)
		if recovered.Authority.Node != restoredMotion.Authority.Node || recovered.Authority.Cell != restoredMotion.Authority.Cell ||
			recovered.Authority.Epoch != restoredMotion.Authority.Epoch+1 ||
			recovered.Authority.Incarnation == restoredMotion.Authority.Incarnation || recovered.Fencing == restoredMotion.Fencing ||
			recovered.State.Velocity != velocityRequest.Command.Vector || recovered.State.Position.X <= restoredMotion.State.Position.X {
			t.Fatalf("restored motion did not resume under a fresh authority: %+v", recovered)
		}
		oldActor := mesh.Identity{Node: restoredMotion.Authority.Node, Incarnation: restoredMotion.Authority.Incarnation}
		staleWrite := recovered.State
		position := staleWrite.Position
		position.X++
		if err := staleWrite.ApplyKinematics(entity.Command{Target: restoredMotion.Authority.Entity, Kind: entity.Move, Vector: position}); err != nil {
			t.Fatal(err)
		}
		if _, err := store.Commit(ha.ctx, oldActor, recovered, authority.Update{State: staleWrite}); !errors.Is(err, authority.ErrFenced) {
			t.Fatalf("old authority was not fenced on the restored cluster: %v", err)
		}
		requireAuthority(t, ha.awaitCommand(ha.east, velocityRequest),
			recovered.Authority.Entity, recovered.Authority.Node, recovered.Authority.Epoch)
		t.Log("confirmed hot work rows before backup and after restore, with the checkpoint velocity and a new authority fence")
	}
	if _, err := ha.command(ha.ctx, ha.west, moveRequest(movement.ID, initial.Entity, 9)); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("snapshot did not restore the handoff receipt: %v", err)
	}
	ha.checkReceipt(checkpoint)
	view := ha.awaitView(ha.west, authorityRegion(8), initial.Entity, 8, "arrival", "reached")
	t.Logf("snapshot restored to new members and overdue timer observed in %s", time.Since(restoring))
	ha.awaitStatus(ha.west, "/readyz", http.StatusOK)
	ha.awaitStatus(ha.east, "/readyz", http.StatusOK)
	if view.Version != initialView.Version+3 || string(view.Components["checkpoint"]) != "included" ||
		view.Components["after-cut"] != nil {
		t.Fatalf("expected exact snapshot cut plus one timer update: %+v", view)
	}
	chunk, found, err := store.ReadChunk(ha.ctx, ha.config, chunkID)
	if err != nil || !found || chunk.Version != initialVersion || string(chunk.Data) != "terrain at checkpoint" {
		t.Fatalf("restored terrain=%+v found=%t err=%v", chunk, found, err)
	}
	var checkpointEntries, movementEntries, timerEntries, velocityEntries int
	_, err = store.ReplayJournal(ha.ctx, 0, func(entry authority.JournalEntry) error {
		switch entry.ID {
		case "command:" + checkpoint.ID:
			checkpointEntries++
		case "command:" + movement.ID:
			movementEntries++
		case "command:" + afterCut.ID, "command:" + lostEffect.ID:
			return fmt.Errorf("journal exposed a command after the restored cut")
		}
		if verifiedWorkRows && entry.Entity == restoredMotion.Authority.Entity {
			switch entry.ID {
			case "command:" + velocityRequest.ID:
				velocityEntries++
			case "command:" + stopRequest.ID:
				return fmt.Errorf("journal exposed the mover stop after the snapshot")
			}
		}
		if entry.Effect != nil && entry.Outcome == authority.Applied && entry.Effect.Key == "arrival" {
			timerEntries++
		}
		return nil
	})
	if err != nil || checkpointEntries != 1 || movementEntries != 1 || timerEntries != 1 ||
		(verifiedWorkRows && velocityEntries != 1) {
		t.Fatalf("journal after restore: checkpoint=%d movement=%d timer=%d velocity=%d err=%v",
			checkpointEntries, movementEntries, timerEntries, velocityEntries, err)
	}
	if floor, err := store.RaiseEntityIDFloor(ha.ctx, lost.Entity); err != nil || floor != lost.Entity {
		t.Fatalf("could not reserve the pre-disaster ID range: %d %v", floor, err)
	}
	next := ha.spawn(ha.west, "after-restore", -4)
	if next.Entity <= lost.Entity {
		t.Fatalf("restored timeline reused an issued ID: %d followed by %d", lost.Entity, next.Entity)
	}
}

func (h *haCluster) snapshotClusterID() uint64 {
	h.t.Helper()
	var clusterID uint64
	waitFor(h.t, h.ctx, "all snapshot members report one nonzero cluster identity", func(ctx context.Context) error {
		statuses, err := h.endpointStatuses(ctx)
		if err != nil {
			return err
		}
		if len(statuses) != len(h.members) {
			return fmt.Errorf("snapshot endpoint status count: %d", len(statuses))
		}
		id := statuses[0].Status.Header.ClusterID
		for _, status := range statuses {
			if id == 0 || status.Status.Header.ClusterID != id {
				return fmt.Errorf("snapshot endpoints have inconsistent cluster identities")
			}
		}
		clusterID = id
		return nil
	})
	return clusterID
}

func (h *haCluster) awaitSnapshotMotion(store *authority.Store, id foundation.EntityID, after foundation.Version) authority.Record {
	h.t.Helper()
	var witness authority.Record
	waitFor(h.t, h.ctx, "snapshot mover advances with verified work rows", func(ctx context.Context) error {
		current, err := store.GetActive(ctx, id)
		if err != nil {
			return err
		}
		if current.State.Version <= after {
			return fmt.Errorf("motion version %d has not advanced from %d", current.State.Version, after)
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, h.eastOps+"/metrics", nil)
		if err != nil {
			return err
		}
		reply, err := h.client.Do(request)
		if err != nil {
			return err
		}
		defer reply.Body.Close()
		if reply.StatusCode != http.StatusOK {
			return fmt.Errorf("motion worker metrics returned %s", reply.Status)
		}
		scanner := bufio.NewScanner(reply.Body)
		for scanner.Scan() {
			const key = `dwe_world_work_tick_revision_hint_total{kind="verified_rows"} `
			value, found := strings.CutPrefix(scanner.Text(), key)
			if !found {
				continue
			}
			verified, err := strconv.ParseUint(value, 10, 64)
			if err != nil {
				return err
			}
			if verified > 0 {
				witness = current
				return nil
			}
			break
		}
		if err := scanner.Err(); err != nil {
			return err
		}
		return fmt.Errorf("motion worker has not verified any work rows")
	})
	return witness
}

func haCommand(id foundation.EntityID, requestID, key, value string) mesh.CommandRequest {
	return mesh.CommandRequest{ID: requestID, Command: entity.Command{
		Target: id, Kind: entity.SetComponent, Key: key,
		Component: entity.Component{Public: true, Data: []byte(value)},
	}}
}

func waitForTime(t *testing.T, ctx context.Context, at time.Time) {
	t.Helper()
	timer := time.NewTimer(time.Until(at))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-timer.C:
	}
}

type haMember struct {
	name, clientURL, peerURL, dataDir string
	process                           *serviceProcess
}

type haCluster struct {
	*authorityCluster
	etcdctl       string
	eastOps       string
	westAdvertise string
	members       []haMember
}

func (ha *haCluster) authorityStore() *authority.Store {
	ha.t.Helper()
	endpoints := make([]string, 0, len(ha.members))
	for _, member := range ha.members {
		endpoints = append(endpoints, member.clientURL)
	}
	kv, err := authoritykv.NewEtcd(endpoints, ha.client)
	if err != nil {
		ha.t.Fatal(err)
	}
	store, err := authority.New(kv, authority.Namespace(ha.config.World, ha.config.Space))
	if err != nil {
		ha.t.Fatal(err)
	}
	return store
}

func startHACluster(t *testing.T, configure ...func(*mesh.Config)) *haCluster {
	t.Helper()
	return startHAClusterWithWestAdvertiser(t, nil, configure...)
}

func startHAClusterWithWestAdvertiser(t *testing.T, advertiseWest func(string) string, configure ...func(*mesh.Config)) *haCluster {
	t.Helper()
	if testing.Short() {
		t.Skip("requires three local etcd members and external cluster tools")
	}
	etcd, err := exec.LookPath("etcd")
	if err != nil {
		t.Skip("etcd is required to form a real three-member quorum")
	}
	etcdctl, err := exec.LookPath("etcdctl")
	if err != nil {
		t.Skip("etcdctl is required to identify the etcd leader")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)

	work := t.TempDir()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	config, err := mesh.LoadConfig(filepath.Join(root, "deployments", "mesh", "config.json"))
	if err != nil {
		t.Fatal(err)
	}
	config.World = foundation.WorldID(strings.ToLower(t.Name()))
	for _, change := range configure {
		change(&config)
	}
	configPath := filepath.Join(work, "mesh.json")
	coordinator, world := buildServices(t, ctx, root, work)
	portCount := 9
	if config.RevisionHintedWorkRead || config.EventWorkMarkerWatch {
		portCount++
	}
	addresses := authorityAddresses(t, portCount)
	client := mesh.NewHTTPClient()
	// Let the worker report its explicit fail-closed error after its store
	// request deadline. An external client timeout is not evidence of a 503.
	client.Timeout = 7 * time.Second
	ha := &haCluster{
		authorityCluster: &authorityCluster{
			t: t, ctx: ctx, client: client, config: config, configPath: configPath, work: work, world: world, etcd: etcd,
			directory: "http://" + addresses[0], west: "http://" + addresses[1], east: "http://" + addresses[2],
		},
		etcdctl: etcdctl,
	}
	if config.RevisionHintedWorkRead || config.EventWorkMarkerWatch {
		ha.eastOps = "http://" + addresses[9]
	}
	ha.members = ha.makeMembers("original", addresses[3:9])
	if config.StandbyFailureProbeGrace != 0 && len(config.StoreEndpoints) == 0 {
		config.StoreEndpoints = strings.Split(ha.endpoints(), ",")
		ha.config = config
	}
	configData, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath, configData, 0o600); err != nil {
		t.Fatal(err)
	}
	if advertiseWest != nil {
		ha.westAdvertise = advertiseWest(ha.west)
	}
	for i := range ha.members {
		ha.startMember(i, "original")
	}
	ha.awaitQuorum()
	process := startService(t, work, "coordinator", coordinator, "-config", configPath, "-listen", addresses[0])
	waitHealthy(t, ctx, "coordinator", client, ha.directory, process)
	ha.westProcess = ha.startWorld("west", "west")
	ha.eastProcess = ha.startWorld("east", "east")
	ha.awaitStatus(ha.west, "/readyz", http.StatusOK)
	ha.awaitStatus(ha.east, "/readyz", http.StatusOK)
	return ha
}

func (h *haCluster) reserveMembers(label string) []haMember {
	return h.makeMembers(label, authorityAddresses(h.t, 2*len(h.members)))
}

func (h *haCluster) makeMembers(label string, addresses []string) []haMember {
	members := make([]haMember, len(addresses)/2)
	for i := range members {
		name := fmt.Sprintf("%s-%d", label, i+1)
		members[i] = haMember{
			name: name, clientURL: "http://" + addresses[2*i], peerURL: "http://" + addresses[2*i+1],
			dataDir: filepath.Join(h.work, name+"-data"),
		}
	}
	return members
}

func (h *haCluster) endpoints() string {
	endpoints := make([]string, 0, len(h.members))
	for _, member := range h.members {
		endpoints = append(endpoints, member.clientURL)
	}
	return strings.Join(endpoints, ",")
}

func (h *haCluster) bootstrap() string {
	peers := make([]string, 0, len(h.members))
	for _, member := range h.members {
		peers = append(peers, member.name+"="+member.peerURL)
	}
	return strings.Join(peers, ",")
}

func (h *haCluster) clusterToken() string {
	return filepath.Base(h.work) + "-" + h.members[0].name
}

func (h *haCluster) startMember(index int, operation string) {
	h.t.Helper()
	member := &h.members[index]
	member.process = startService(h.t, h.work, member.name+"-"+operation, h.etcd,
		"--name", member.name, "--data-dir", member.dataDir,
		"--listen-client-urls", member.clientURL, "--advertise-client-urls", member.clientURL,
		"--listen-peer-urls", member.peerURL, "--initial-advertise-peer-urls", member.peerURL,
		"--initial-cluster", h.bootstrap(), "--initial-cluster-token", h.clusterToken(), "--log-level", "warn")
}

func (h *haCluster) startWorld(name string, node foundation.NodeID) *serviceProcess {
	h.t.Helper()
	endpoint, advertised := h.west, h.west
	if node == "east" {
		endpoint, advertised = h.east, h.east
	} else if h.westAdvertise != "" {
		advertised = h.westAdvertise
	}
	flags := []string{"-mesh", h.configPath, "-node", string(node),
		"-listen", strings.TrimPrefix(endpoint, "http://"), "-advertise", advertised, "-directory", h.directory,
		"-store", h.endpoints()}
	if node == "east" && h.eastOps != "" {
		flags = append(flags, "-ops-listen", strings.TrimPrefix(h.eastOps, "http://"))
	}
	process := startService(h.t, h.work, name, h.world, flags...)
	waitHealthy(h.t, h.ctx, name, h.client, endpoint, process)
	return process
}

func (h *haCluster) awaitStatus(endpoint, path string, status int) {
	h.t.Helper()
	waitFor(h.t, h.ctx, fmt.Sprintf("%s%s returns %d", endpoint, path, status), func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+path, nil)
		if err != nil {
			return err
		}
		response, err := h.client.Do(req)
		if err != nil {
			return err
		}
		defer response.Body.Close()
		if response.StatusCode != status {
			return fmt.Errorf("received %s", response.Status)
		}
		return nil
	})
}

func (h *haCluster) awaitQuorum() {
	h.t.Helper()
	waitFor(h.t, h.ctx, "all three etcd endpoints can reach quorum", func(ctx context.Context) error {
		_, err := h.ctl(ctx, h.endpoints(), "endpoint", "health")
		return err
	})
}

type haEndpointStatus struct {
	Endpoint string
	Status   struct {
		Header struct {
			MemberID  uint64 `json:"member_id"`
			ClusterID uint64 `json:"cluster_id"`
		}
		Leader uint64
	}
}

func (h *haCluster) endpointStatuses(ctx context.Context) ([]haEndpointStatus, error) {
	raw, err := h.ctl(ctx, h.endpoints(), "--write-out=json", "endpoint", "status")
	if err != nil {
		return nil, err
	}
	var statuses []haEndpointStatus
	if err := json.Unmarshal(raw, &statuses); err != nil {
		return nil, err
	}
	return statuses, nil
}

func (h *haCluster) leader() int {
	h.t.Helper()
	leader := -1
	waitFor(h.t, h.ctx, "etcd leader reported by member status", func(ctx context.Context) error {
		statuses, err := h.endpointStatuses(ctx)
		if err != nil {
			return err
		}
		for _, status := range statuses {
			if status.Status.Leader == 0 || status.Status.Leader != status.Status.Header.MemberID {
				continue
			}
			for index, member := range h.members {
				if member.clientURL == status.Endpoint {
					leader = index
					return nil
				}
			}
		}
		return fmt.Errorf("no elected leader in endpoint status")
	})
	return leader
}

func (h *haCluster) ctl(ctx context.Context, endpoints string, args ...string) ([]byte, error) {
	flags := []string{"--endpoints", endpoints, "--dial-timeout=2s", "--command-timeout=4s"}
	command := exec.CommandContext(ctx, h.etcdctl, append(flags, args...)...)
	output, err := command.Output()
	if err != nil {
		if failure, ok := err.(*exec.ExitError); ok {
			return nil, fmt.Errorf("etcdctl %s: %w: %s", strings.Join(args, " "), err, failure.Stderr)
		}
		return nil, fmt.Errorf("etcdctl %s: %w", strings.Join(args, " "), err)
	}
	return output, nil
}

func (h *haCluster) awaitRecoveredOwner(endpoint string, request mesh.CommandRequest, prior mesh.Authority) mesh.Authority {
	h.t.Helper()
	var recovered mesh.Authority
	waitFor(h.t, h.ctx, "restarted worker recovers entity authority", func(ctx context.Context) error {
		got, err := h.command(ctx, endpoint, request)
		if err != nil {
			return err
		}
		if got.Node != prior.Node || got.Cell != prior.Cell || got.Entity != prior.Entity ||
			got.Epoch != prior.Epoch+1 || got.Incarnation == prior.Incarnation {
			return fmt.Errorf("authority after worker restart = %+v", got)
		}
		recovered = got
		return nil
	})
	return recovered
}

func (h *haCluster) scheduleArrival(id foundation.EntityID, due time.Time) {
	h.t.Helper()
	request := mesh.TimerRequest{
		ID: "ha-arrival", At: due,
		Command: haCommand(id, "", "arrival", "reached").Command,
	}
	if err := h.call(h.ctx, h.west, "/v2/timer", request, nil); err != nil {
		h.t.Fatalf("acknowledge arrival timer: %v", err)
	}
}

func (h *haCluster) checkReceipt(request mesh.CommandRequest) {
	h.t.Helper()
	h.awaitCommand(h.east, request)
	conflict := request
	conflict.Command.Component.Data = []byte("replacement")
	if _, err := h.command(h.ctx, h.east, conflict); !httpStatus(err, http.StatusConflict) {
		h.t.Fatalf("receipt did not reject a different payload for %q: %v", request.ID, err)
	}
}
