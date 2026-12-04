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
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	v1 "distributed_world_engine/management/v1"
)

func TestProductionManagementRetiresOnlyDetachedUnassignedWorkers(t *testing.T) {
	cluster := startGeometryCluster(t)
	management := startTopologyControlManagement(cluster, cluster.store)
	ctx, scope := cluster.ctx, management.scope
	store := geometryAuthorityStore(cluster)
	admissions, retirements := management.connect("admit"), management.connect("retire")
	caps, err := retirements.Capabilities(ctx)
	if err != nil || !slices.Equal(caps.Control, []string{v1.NodeRetirementAction}) {
		t.Fatalf("retirement discovery: %+v %v", caps.Control, err)
	}
	command := func(worker foundation.NodeID) v1.NodeRetirementRequest {
		return v1.NodeRetirementRequest{WorkerID: worker, Confirm: worker, RequestID: "maintenance-retirement"}
	}
	if _, err := retirements.NodeRetirement(ctx, scope, command("west")); !errors.Is(err, v1.ErrConflict) {
		t.Fatalf("retirement of an active Worker: %v", err)
	}
	if _, err := retirements.NodeRetirement(ctx, scope, command("unregistered-worker")); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("retirement of an unknown Worker: %v", err)
	}
	target := v1.NodeAdmissionTarget{WorkerID: "retirement-candidate", CellID: "retirement-cell", Zone: "retirement-zone"}
	if _, err := admissions.NodeRetirement(ctx, scope, command(target.WorkerID)); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("admission grant authorized permanent retirement: %v", err)
	}
	add := v1.NodeAdmissionRequest{NodeAdmissionTarget: target, Confirm: target, RequestID: "retirement-setup"}
	if _, err := admissions.NodeAdmission(ctx, scope, add); err != nil {
		t.Fatal(err)
	}
	address := authorityAddresses(t, 1)[0]
	endpoint := "http://" + address
	process := startGeometryWorker(cluster, "retirement-ready-candidate", string(target.WorkerID), endpoint, cluster.store)
	awaitStickyResizeReady(t, cluster, endpoint, http.StatusServiceUnavailable)
	if _, err := retirements.NodeRetirement(ctx, scope, command(target.WorkerID)); !errors.Is(err, v1.ErrConflict) {
		t.Fatalf("a connected but unassigned Worker retired: %v", err)
	}
	member, err := store.Member(ctx, target.WorkerID)
	if err != nil || member.Cell != target.CellID || member.Endpoint != endpoint {
		t.Fatalf("connected Worker was unexpectedly changed: %+v %v", member, err)
	}
	layout := cluster.topology(cluster.east)
	detachNativeWorker(t, process)
	if _, err := store.Member(ctx, target.WorkerID); !errors.Is(err, authority.ErrNoMember) {
		t.Fatalf("Worker did not detach: %v", err)
	}
	if os.Getenv("WF_STUDIO_RETIREMENT_BROWSER") == "1" {
		management.browserTopology(ctx, v1.NodeRetirementAction, "permanently retires a detached Worker",
			[]string{"WF_STUDIO_RETIREMENT_WORKER=" + string(target.WorkerID), "WF_STUDIO_RETIREMENT_CELL=" + string(target.CellID)}, func(rows []json.RawMessage) string {
				var entry struct {
					ID string `json:"eventId"`
					v1.ControlScope
					Principal, Action, Outcome string
					RetirementWorker           foundation.NodeID
				}
				if len(rows) != 1 {
					t.Fatalf("expected one scoped Worker retirement audit: %d", len(rows))
				}
				if err := json.Unmarshal(rows[0], &entry); err != nil || entry.ID == "" || entry.ControlScope != scope ||
					entry.RetirementWorker != target.WorkerID || entry.Principal != "retirement-operator" ||
					entry.Action != v1.NodeRetirementAction || entry.Outcome != "retired" {
					t.Fatalf("unexpected Worker retirement audit: %+v %v", entry, err)
				}
				return entry.ID
			})
	}

	binary := filepath.Join(cluster.work, "wfctl-retirement")
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, "./cmd/wfctl")
	build.Dir = "../.."
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build wfctl: %v %s", err, output)
	}
	cli := exec.CommandContext(ctx, binary, "admin", v1.NodeRetirementAction, "-runtime", management.origin,
		"-ca-file", management.ca, "-client-cert-file", management.clientCert, "-client-key-file", management.clientKey,
		"-token-file", management.tokens["retire"], "-world", string(scope.WorldID), "-space", string(scope.SpaceID),
		"-instance", scope.InstanceID, "-request-id", command(target.WorkerID).RequestID,
		"-worker", string(target.WorkerID), "-confirm-worker", string(target.WorkerID))
	out, err := cli.CombinedOutput()
	var retired v1.NodeRetirementReceipt
	if err != nil || json.Unmarshal(out, &retired) != nil || retired.ControlScope != scope ||
		retired.NodeAdmissionTarget != target || retired.RequestID != command(target.WorkerID).RequestID || retired.Outcome != "retired" {
		t.Fatalf("CLI retirement did not return the durable placement: %v %s", err, out)
	}
	if repeat, err := retirements.NodeRetirement(ctx, scope, command(target.WorkerID)); err != nil || repeat != retired {
		t.Fatalf("Worker retirement retry changed the canonical result: %+v %v", repeat, err)
	}
	stored, err := store.NodeAdmission(ctx, target.WorkerID)
	if err != nil || !stored.Retired || stored.Cell != target.CellID || stored.Zone != target.Zone {
		t.Fatalf("missing persistent retirement and its original binding: %+v %v", stored, err)
	}
	if _, err := admissions.NodeAdmission(ctx, scope, add); !errors.Is(err, v1.ErrConflict) {
		t.Fatalf("retired Worker identity was admitted again: %v", err)
	}
	restart := startService(t, cluster.work, "retired-worker-cannot-register", cluster.world, "-mesh", cluster.configPath,
		"-node", string(target.WorkerID), "-listen", address, "-advertise", endpoint, "-directory", cluster.directory, "-store", cluster.store)
	select {
	case <-restart.done:
		if restart.waitErr == nil {
			t.Fatal("retired Worker exited successfully")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("retired Worker process was able to start again")
	}
	actual := cluster.topology(cluster.east)
	if actual.Version != layout.Version || !slices.Equal(actual.Assignments, layout.Assignments) {
		t.Fatalf("retirement changed the active layout: %+v", actual)
	}
	t.Logf("published durable retirement for %s; actual restart rejected and topology stayed at version %d", target.WorkerID, actual.Version)
}
