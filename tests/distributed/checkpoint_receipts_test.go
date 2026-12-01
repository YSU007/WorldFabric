package distributed_test

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeReceiptInspectionBindsServingEtcdMember(t *testing.T) {
	ha := startHACluster(t)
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
	initial := ha.spawn(ha.west, "receipt-member", -8)
	command := haCommand(initial.Entity, "receipt-member-write", "inspection", "original")
	requireAuthority(t, ha.awaitCommand(ha.west, command), initial.Entity, "west", initial.Epoch)

	statuses, err := ha.endpointStatuses(ha.ctx)
	if err != nil || len(statuses) != len(ha.members) {
		t.Fatalf("read endpoint status: %+v %v", statuses, err)
	}
	seen := make(map[uint64]bool, len(statuses))
	var first authority.ReceiptInspection
	leaders := 0
	for _, status := range statuses {
		id := status.Status.Header.MemberID
		cluster := status.Status.Header.ClusterID
		isLeader := id == status.Status.Leader
		if isLeader {
			leaders++
		}
		if id == 0 || cluster == 0 || status.Status.Leader == 0 || seen[id] ||
			!slices.ContainsFunc(ha.members, func(member haMember) bool { return member.clientURL == status.Endpoint }) {
			t.Fatalf("unexpected endpoint identity: %+v", status)
		}
		args := []string{"inspect-receipts", "-world", string(ha.config.World), "-space", string(ha.config.Space),
			"-store", status.Endpoint, "-receipt", fmt.Sprintf("%d:command:%s", initial.Entity, command.ID),
			"-receipt", fmt.Sprintf("%d:command:absent", initial.Entity)}
		output, err := exec.CommandContext(ha.ctx, worldctl, args...).CombinedOutput()
		if err != nil {
			t.Fatalf("inspect receipts through %s: %v\n%s", status.Endpoint, err, output)
		}
		var report authority.ReceiptInspection
		if err := json.Unmarshal(output, &report); err != nil || report.MemberID != id || report.ClusterID != cluster ||
			len(report.Receipts) != 2 || !report.Receipts[0].Found || report.Receipts[0].Outcome != authority.Applied ||
			report.Receipts[1].Found || report.SnapshotRevision < report.Receipts[0].Revision {
			t.Fatalf("receipt evidence does not match endpoint status %+v: %v\n%s", status, err, output)
		}
		if len(seen) == 0 {
			first = report
		} else if report.ClusterID != first.ClusterID || !slices.Equal(report.Receipts, first.Receipts) {
			t.Fatalf("members disagreed on immutable receipt evidence: %+v vs %+v", first, report)
		}
		seen[id] = true
		t.Logf("forced endpoint %s serving member=%d cluster=%d leader=%t snapshot=%d receipt=%d",
			status.Endpoint, report.MemberID, report.ClusterID, isLeader, report.SnapshotRevision, report.Receipts[0].Revision)
	}
	if leaders != 1 {
		t.Fatalf("expected matching receipt reads through one leader and two followers, found %d leaders", leaders)
	}
}

func (h *haCluster) readCheckpointReceipts(worldctl, filename string, commands []mesh.CommandRequest) string {
	h.t.Helper()
	args := []string{"inspect-receipts", "-world", string(h.config.World), "-space", string(h.config.Space), "-store", h.endpoints()}
	for _, command := range commands {
		args = append(args, "-receipt", fmt.Sprintf("%d:command:%s", command.Command.Target, command.ID))
	}
	output, err := exec.CommandContext(h.ctx, worldctl, args...).CombinedOutput()
	if err != nil {
		h.t.Fatalf("capture %s: %v\n%s", filename, err, output)
	}
	path := filepath.Join(h.work, filename)
	if err := os.WriteFile(path, output, 0600); err != nil {
		h.t.Fatal(err)
	}
	h.t.Logf("%s: %s", filename, strings.TrimSpace(string(output)))
	return path
}

func (h *haCluster) checkCheckpointReceipts(root, status, before, after string, retained, missing int, bumped bool) {
	h.t.Helper()
	decode := func(path string, target any) []byte {
		h.t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			h.t.Fatal(err)
		}
		if err := json.Unmarshal(raw, target); err != nil {
			h.t.Fatalf("decode %s: %v", filepath.Base(path), err)
		}
		return raw
	}
	var cut struct {
		Revision int64 `json:"revision"`
	}
	var source, restored authority.ReceiptInspection
	h.t.Logf("checkpoint status.json: %s", strings.TrimSpace(string(decode(status, &cut))))
	decode(before, &source)
	decode(after, &restored)
	if cut.Revision <= 0 || source.ClusterID == 0 || restored.ClusterID == 0 || source.ClusterID == restored.ClusterID ||
		source.SnapshotRevision <= cut.Revision || restored.SnapshotRevision < cut.Revision ||
		(bumped && restored.SnapshotRevision <= source.SnapshotRevision) ||
		len(source.Receipts) != retained+missing || len(restored.Receipts) != len(source.Receipts) {
		h.t.Fatalf("receipt reports do not represent the expected cut and independent cluster: %+v / %+v / %+v", cut, source, restored)
	}
	var kept, lost int
	for i, original := range source.Receipts {
		recovered := restored.Receipts[i]
		if !original.Found || original.Outcome != authority.Applied || original.Revision <= 0 ||
			original.Revision > source.SnapshotRevision || original.Digest == "" ||
			original.Entity != recovered.Entity || original.ID != recovered.ID {
			h.t.Fatalf("unconfirmed source receipt or wrong recovered selection: %+v / %+v", original, recovered)
		}
		if original.Revision <= cut.Revision {
			if recovered != original {
				h.t.Fatalf("receipt within snapshot changed: %+v / %+v", original, recovered)
			}
			kept++
		} else {
			if recovered.Found {
				h.t.Fatalf("post-cut receipt survived: %+v / %+v", original, recovered)
			}
			lost++
		}
	}
	if kept != retained || lost != missing {
		h.t.Fatalf("cut retained %d and excluded %d receipts, expected %d and %d", kept, lost, retained, missing)
	}
	h.t.Logf("snapshot cut revision %d: %d retained and %d acknowledged after the cut", cut.Revision, kept, lost)
	python, err := exec.LookPath("python3")
	if err != nil {
		h.t.Log("python3 not available for the independent offline reconciliation")
		return
	}
	output, err := exec.CommandContext(h.ctx, python, "-B", filepath.Join(root, "tools", "reconcile_checkpoint_receipts.py"), status, before, after).CombinedOutput()
	if err != nil {
		h.t.Fatalf("offline checkpoint reconciliation: %v\n%s", err, output)
	}
	var report struct {
		Status    string `json:"status"`
		Revision  int64  `json:"checkpoint_revision"`
		Retained  int    `json:"retained"`
		Missing   int    `json:"missing_after_cut"`
		Selection int    `json:"acknowledged_before_restore"`
	}
	if err := json.Unmarshal(output, &report); err != nil || report.Status != "verified" || report.Revision != cut.Revision ||
		report.Retained != kept || report.Missing != lost || report.Selection != len(source.Receipts) {
		h.t.Fatalf("offline checkpoint reconciliation disagrees with the Go audit: %v\n%s", err, output)
	}
	h.t.Logf("offline checkpoint reconciliation: %s", strings.TrimSpace(string(output)))
}
