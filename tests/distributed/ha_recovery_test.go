package distributed_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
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
	if testing.Short() {
		t.Skip("requires three local etcd members and external snapshot tools")
	}
	etcdutl, err := exec.LookPath("etcdutl")
	if err != nil {
		t.Skip("etcdutl is required to restore a real etcd snapshot")
	}
	ha := startHACluster(t)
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

	due := time.Now().UTC().Add(5 * time.Second)
	ha.scheduleArrival(initial.Entity, due)
	snapshot := filepath.Join(ha.work, "authority.db")
	saving := time.Now()
	if _, err := ha.ctl(ha.ctx, ha.members[ha.leader()].clientURL, "snapshot", "save", snapshot); err != nil {
		t.Fatal(err)
	}
	if !time.Now().Before(due) {
		t.Fatal("snapshot did not finish before the timer deadline")
	}
	t.Logf("authority snapshot saved in %s", time.Since(saving))

	afterCut := haCommand(initial.Entity, "after-snapshot", "after-cut", "acknowledged-after-backup")
	requireAuthority(t, ha.awaitCommand(ha.east, afterCut), initial.Entity, "east", migrated.Epoch)
	ha.awaitView(ha.west, authorityRegion(8), initial.Entity, 8, "after-cut", "acknowledged-after-backup")

	if version, err := originalStore.WriteChunk(ha.ctx, ha.config, chunkID, initialVersion, []byte("after cut")); err != nil || version <= initialVersion {
		t.Fatalf("could not advance terrain after checkpoint: %d %v", version, err)
	}

	lost := ha.spawn(ha.west, "allocated-after-cut", -9)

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
		command := exec.CommandContext(ha.ctx, etcdutl, "snapshot", "restore", snapshot,
			"--data-dir", member.dataDir, "--name", member.name,
			"--initial-advertise-peer-urls", member.peerURL,
			"--initial-cluster", ha.bootstrap(), "--initial-cluster-token", ha.clusterToken())
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("restore %s: %v\n%s", member.name, err, output)
		}
	}
	for i := range ha.members {
		ha.startMember(i, "restored")
	}
	ha.awaitQuorum()
	ha.westProcess = ha.startWorld("west-restored", "west")
	ha.eastProcess = ha.startWorld("east-restored", "east")

	ha.awaitRecoveredOwner(ha.west, movement, migrated)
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
	store := ha.authorityStore()
	chunk, found, err := store.ReadChunk(ha.ctx, ha.config, chunkID)
	if err != nil || !found || chunk.Version != initialVersion || string(chunk.Data) != "terrain at checkpoint" {
		t.Fatalf("restored terrain=%+v found=%t err=%v", chunk, found, err)
	}
	var checkpointEntries, movementEntries, timerEntries int
	_, err = store.ReplayJournal(ha.ctx, 0, func(entry authority.JournalEntry) error {
		switch entry.ID {
		case "command:" + checkpoint.ID:
			checkpointEntries++
		case "command:" + movement.ID:
			movementEntries++
		case "command:" + afterCut.ID:
			return fmt.Errorf("journal exposed a command after the restored cut")
		}
		if entry.Effect != nil && entry.Outcome == authority.Applied && entry.Effect.Key == "arrival" {
			timerEntries++
		}
		return nil
	})
	if err != nil || checkpointEntries != 1 || movementEntries != 1 || timerEntries != 1 {
		t.Fatalf("journal after restore: checkpoint=%d movement=%d timer=%d err=%v", checkpointEntries, movementEntries, timerEntries, err)
	}
	if floor, err := store.RaiseEntityIDFloor(ha.ctx, lost.Entity); err != nil || floor != lost.Entity {
		t.Fatalf("could not reserve the pre-disaster ID range: %d %v", floor, err)
	}
	next := ha.spawn(ha.west, "after-restore", -4)
	if next.Entity <= lost.Entity {
		t.Fatalf("restored timeline reused an issued ID: %d followed by %d", lost.Entity, next.Entity)
	}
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
	etcdctl string
	members []haMember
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
	configData, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath, configData, 0o600); err != nil {
		t.Fatal(err)
	}
	coordinator, world := buildServices(t, ctx, root, work)
	addresses := authorityAddresses(t, 9)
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
	ha.members = ha.makeMembers("original", addresses[3:])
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
	endpoint := h.west
	if node == "east" {
		endpoint = h.east
	}
	process := startService(h.t, h.work, name, h.world, "-mesh", h.configPath, "-node", string(node),
		"-listen", strings.TrimPrefix(endpoint, "http://"), "-advertise", endpoint, "-directory", h.directory,
		"-store", h.endpoints())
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

func (h *haCluster) leader() int {
	h.t.Helper()
	leader := -1
	waitFor(h.t, h.ctx, "etcd leader reported by member status", func(ctx context.Context) error {
		raw, err := h.ctl(ctx, h.endpoints(), "--write-out=json", "endpoint", "status")
		if err != nil {
			return err
		}
		var statuses []struct {
			Endpoint string
			Status   struct {
				Header struct {
					MemberID uint64 `json:"member_id"`
				}
				Leader uint64
			}
		}
		if err := json.Unmarshal(raw, &statuses); err != nil {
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
