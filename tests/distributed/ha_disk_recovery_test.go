package distributed_test

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/protocol/mesh"
)

func TestAuthorityEtcdReplacesVoterWithDamagedWAL(t *testing.T) {
	ha := startHACluster(t)
	leader := ha.leader()
	failed := (leader + 1) % len(ha.members)
	healthy := ha.members[leader].clientURL
	originalStatuses, err := ha.endpointStatuses(ha.ctx)
	if err != nil || len(originalStatuses) != len(ha.members) {
		t.Fatalf("initial voter status: %+v, %v", originalStatuses, err)
	}
	originalIDs := make(map[string]uint64, len(originalStatuses))
	clusterID := originalStatuses[0].Status.Header.ClusterID
	for _, status := range originalStatuses {
		if status.Status.Header.MemberID == 0 || clusterID == 0 || status.Status.Header.ClusterID != clusterID {
			t.Fatalf("invalid original voter identity: %+v", status)
		}
		originalIDs[status.Endpoint] = status.Status.Header.MemberID
	}
	store := ha.authorityStore()
	spawned := ha.spawn(ha.west, "voter-disk-recovery", -8)
	old := failoverRecord(t, ha.ctx, store, spawned.Entity)
	movement := moveRequest("handoff-before-disk-failure", spawned.Entity, 8)
	owner := ha.awaitCommand(ha.west, movement)
	requireAuthority(t, owner, spawned.Entity, "east", spawned.Epoch+1)
	baseline := haCommand(spawned.Entity, "before-disk-failure", "checkpoint", "acknowledged")
	requireAuthority(t, ha.awaitCommand(ha.west, baseline), spawned.Entity, "east", owner.Epoch)
	due := time.Now().UTC().Add(6 * time.Second)
	ha.scheduleArrival(spawned.Entity, due)
	before := failoverRecord(t, ha.ctx, store, spawned.Entity)
	if before.Authority != owner || before.Fencing == "" || before.Fencing == old.Fencing ||
		len(before.Timers) != 1 || before.Timers[0].ID != "ha-arrival" || !before.Timers[0].At.Equal(due) {
		t.Fatalf("missing acknowledged handoff or durable timer before disk damage: %+v", before)
	}

	lost := ha.members[failed]
	lostID := originalIDs[lost.clientURL]
	if lostID == 0 {
		t.Fatalf("victim endpoint had no original identity: %s", lost.clientURL)
	}
	lost.process.stop()
	damageFixtureWAL(t, ha.work, lost.dataDir)
	ha.startMember(failed, "damaged-wal")
	assertVoterRejectedDamagedWAL(t, ha, ha.members[failed])

	degraded := haCommand(spawned.Entity, "healthy-quorum-write", "degraded", "acknowledged")
	requireAuthority(t, ha.awaitCommand(ha.west, degraded), spawned.Entity, "east", owner.Epoch)
	ha.awaitStatus(ha.east, "/readyz", http.StatusOK)
	_, survivor := failoverStore(t, ha.config, []string{healthy})
	witness := failoverRecord(t, ha.ctx, survivor, spawned.Entity)
	if witness.Authority != before.Authority || witness.Fencing != before.Fencing ||
		string(witness.State.Components["degraded"].Data) != "acknowledged" || witness.Revision <= before.Revision {
		t.Fatalf("healthy quorum did not persist the acknowledged command with the original owner: %+v", witness)
	}

	replacementID := replaceDamagedVoter(t, ha, failed, healthy, lostID)
	ha.awaitQuorum()
	waitFor(t, ha.ctx, "original cluster and two healthy voters with one promoted replacement", func(ctx context.Context) error {
		statuses, err := ha.endpointStatuses(ctx)
		if err != nil {
			return err
		}
		members, err := diskRecoveryVoters(ctx, ha, healthy)
		if err != nil {
			return err
		}
		if len(statuses) != len(originalIDs) || len(members) != len(originalIDs) || members[lostID].ID != 0 {
			return fmt.Errorf("unexpected surviving membership: endpoint statuses=%+v members=%+v", statuses, members)
		}
		leaderID := statuses[0].Status.Leader
		seen := make(map[uint64]bool, len(statuses))
		for _, status := range statuses {
			expectedID := originalIDs[status.Endpoint]
			if status.Endpoint == lost.clientURL {
				expectedID = replacementID
			}
			id := status.Status.Header.MemberID
			member := members[id]
			if id == 0 || seen[id] || id != expectedID || status.Status.Header.ClusterID != clusterID ||
				leaderID == 0 || status.Status.Leader != leaderID || member.ID != id || member.Learner ||
				len(member.ClientURLs) != 1 || member.ClientURLs[0] != status.Endpoint {
				return fmt.Errorf("endpoint %s does not identify the expected voting member: %+v, member=%+v", status.Endpoint, status, member)
			}
			seen[id] = true
		}
		return nil
	})
	// Read through only the replacement endpoint, keeping the same Worker
	// processes, URLs, authoritative incarnation and fencing token.
	_, replacement := failoverStore(t, ha.config, []string{lost.clientURL})
	rebuilt := failoverRecord(t, ha.ctx, replacement, spawned.Entity)
	if rebuilt.Authority != before.Authority || rebuilt.Fencing != before.Fencing ||
		rebuilt.Revision < witness.Revision || !reflect.DeepEqual(rebuilt.State.Components["degraded"], witness.State.Components["degraded"]) {
		t.Fatalf("replacement voter did not serve the durable degraded write: %+v", rebuilt)
	}
	recovered := haCommand(spawned.Entity, "after-promoting-voter", "recovered", "acknowledged")
	requireAuthority(t, ha.awaitCommand(ha.east, recovered), spawned.Entity, "east", owner.Epoch)
	ha.awaitView(ha.west, authorityRegion(8), spawned.Entity, 8, "arrival", "reached")
	finished := failoverRecord(t, ha.ctx, replacement, spawned.Entity)
	if finished.Authority != before.Authority || finished.Fencing != before.Fencing || len(finished.Timers) != 0 ||
		finished.State.Version != before.State.Version+3 || finished.State.ViewVersion != before.State.ViewVersion+3 ||
		string(finished.State.Components["checkpoint"].Data) != "acknowledged" ||
		string(finished.State.Components["degraded"].Data) != "acknowledged" ||
		string(finished.State.Components["recovered"].Data) != "acknowledged" ||
		string(finished.State.Components["arrival"].Data) != "reached" {
		t.Fatalf("acknowledged state, authority or exactly one timer effect was lost: %+v", finished)
	}
	for _, command := range []mesh.CommandRequest{baseline, degraded, recovered} {
		ha.checkReceipt(command)
	}
	requireAuthority(t, ha.awaitCommand(ha.west, movement), spawned.Entity, "east", owner.Epoch)
	requireGeometryStaleWriter(t, ha.authorityCluster, ha.west, old, "reject-fence-after-voter-rebuild")
	if afterReplays := failoverRecord(t, ha.ctx, replacement, spawned.Entity); !reflect.DeepEqual(finished, afterReplays) {
		t.Fatalf("replays or stale writer changed the recovered authority record: %+v", afterReplays)
	}
	t.Logf("restored three voting endpoints in cluster %x by replacing %x with %x; surviving quorum write, receipts and one timer effect verified",
		clusterID, lostID, replacementID)
}

func damageFixtureWAL(t *testing.T, fixture, dataDir string) {
	t.Helper()
	if filepath.Dir(dataDir) != fixture {
		t.Fatalf("test data directory escaped its fixture: %s", dataDir)
	}
	walRoot := filepath.Join(dataDir, "member", "wal")
	resolved, err := filepath.EvalSymlinks(walRoot)
	realFixture, fixtureErr := filepath.EvalSymlinks(fixture)
	if err != nil || fixtureErr != nil || resolved != filepath.Join(realFixture, filepath.Base(dataDir), "member", "wal") {
		t.Fatalf("WAL directory escaped the selected voter: %s, %v, %v", resolved, err, fixtureErr)
	}
	wals, err := filepath.Glob(filepath.Join(resolved, "*.wal"))
	if err != nil || len(wals) != 1 {
		t.Fatalf("expected one original test WAL, found %v: %v", wals, err)
	}
	stat, err := os.Lstat(wals[0])
	if err != nil || !stat.Mode().IsRegular() || stat.Size() <= 16 {
		t.Fatalf("expected an existing test WAL segment: %v, %v", stat, err)
	}
	f, err := os.OpenFile(wals[0], os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	// Install an eight-byte frame containing an invalid protobuf record.
	// Do not touch the other voter data or any backend snapshot.
	var frame [16]byte
	binary.LittleEndian.PutUint64(frame[:8], 8)
	for i := 8; i < len(frame); i++ {
		frame[i] = 0xff
	}
	if _, err := f.WriteAt(frame[:], 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
}

func assertVoterRejectedDamagedWAL(t *testing.T, ha *haCluster, member haMember) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ha.ctx, 10*time.Second)
	defer cancel()
	select {
	case <-member.process.done:
	case <-ctx.Done():
		t.Fatalf("etcd accepted the damaged WAL or did not exit: %v", ctx.Err())
	}
	raw, err := os.ReadFile(filepath.Join(ha.work, member.name+"-damaged-wal.log"))
	var failed *exec.ExitError
	if err != nil || !errors.As(member.process.waitErr, &failed) {
		t.Fatalf("damaged voter did not report a real process failure: %v, %v", member.process.waitErr, err)
	}
	for _, line := range strings.Split(string(raw), "\n") {
		var entry struct {
			Message string `json:"msg"`
			Error   string `json:"error"`
		}
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			continue
		}
		if entry.Message == "bootstrap failed" && strings.Contains(entry.Error, "invalid wire-format data") {
			t.Logf("original voter rejected its damaged WAL: %s: %s", entry.Message, entry.Error)
			return
		}
	}
	t.Fatalf("etcd failed without diagnosing damaged WAL bytes: %s", raw)
}

type diskRecoveryMember struct {
	ID         uint64
	Name       string
	PeerURLs   []string
	ClientURLs []string
	Learner    bool `json:"isLearner"`
}

func diskRecoveryVoters(ctx context.Context, ha *haCluster, endpoint string) (map[uint64]diskRecoveryMember, error) {
	raw, err := ha.ctl(ctx, endpoint, "--write-out=json", "member", "list")
	if err != nil {
		return nil, err
	}
	var listed struct{ Members []diskRecoveryMember }
	if err := json.Unmarshal(raw, &listed); err != nil {
		return nil, err
	}
	result := make(map[uint64]diskRecoveryMember, len(listed.Members))
	for _, member := range listed.Members {
		result[member.ID] = member
	}
	return result, nil
}

func replaceDamagedVoter(t *testing.T, ha *haCluster, index int, healthy string, lostID uint64) uint64 {
	t.Helper()
	member := &ha.members[index]
	clusterToken := ha.clusterToken()
	if _, err := ha.ctl(ha.ctx, healthy, "member", "remove", strconv.FormatUint(lostID, 16)); err != nil {
		t.Fatal(err)
	}
	member.name = "reseeded-voter"
	member.dataDir = filepath.Join(ha.work, member.name+"-data")
	if _, err := os.Lstat(member.dataDir); !os.IsNotExist(err) {
		t.Fatalf("replacement must start with a new data directory: %s, %v", member.dataDir, err)
	}
	var raw []byte
	// Strict reconfiguration can reject changes while fewer than the
	// required peers have remained continuously connected for its health
	// window. Retry only this explicit rejection, with strict checks enabled.
	waitFor(t, ha.ctx, "healthy survivors can add a fresh learner", func(ctx context.Context) error {
		var err error
		raw, err = ha.ctl(ctx, healthy, "--write-out=json", "member", "add", member.name, "--peer-urls="+member.peerURL, "--learner")
		if err == nil {
			return nil
		}
		if !strings.Contains(err.Error(), "etcdserver: unhealthy cluster") {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(150 * time.Millisecond):
		}
		return err
	})
	var added struct{ Member diskRecoveryMember }
	if err := json.Unmarshal(raw, &added); err != nil || added.Member.ID == 0 ||
		added.Member.ID == lostID || !added.Member.Learner || len(added.Member.PeerURLs) != 1 || added.Member.PeerURLs[0] != member.peerURL {
		t.Fatalf("replacement was not added as a fresh learner: %s, %v", raw, err)
	}
	member.process = startService(t, ha.work, member.name, ha.etcd,
		"--name", member.name, "--data-dir", member.dataDir,
		"--listen-client-urls", member.clientURL, "--advertise-client-urls", member.clientURL,
		"--listen-peer-urls", member.peerURL, "--initial-advertise-peer-urls", member.peerURL,
		"--initial-cluster", ha.bootstrap(), "--initial-cluster-token", clusterToken, "--initial-cluster-state", "existing", "--log-level", "warn")
	id := strconv.FormatUint(added.Member.ID, 16)
	waitFor(t, ha.ctx, "reseeded etcd learner catches up and promotes", func(ctx context.Context) error {
		select {
		case <-member.process.done:
			t.Fatalf("replacement process exited during reseed: %v", member.process.waitErr)
		default:
		}
		current, err := diskRecoveryVoters(ctx, ha, healthy)
		if err != nil {
			return err
		}
		if observed := current[added.Member.ID]; observed.Name == member.name && !observed.Learner {
			return nil
		}
		_, err = ha.ctl(ctx, healthy, "member", "promote", id)
		return err
	})
	return added.Member.ID
}
