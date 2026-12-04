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

	"distributed_world_engine/internal/authority"

	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestProductionManagementReservesAnExactWorkerPlacement(t *testing.T) {
	cluster := startGeometryCluster(t)
	management := startTopologyControlManagement(cluster, cluster.store)
	ctx := cluster.ctx
	client := management.connect("admit")
	caps, err := client.Capabilities(ctx)
	if err != nil || !slices.Equal(caps.Control, []string{v1.NodeAdmissionAction}) {
		t.Fatalf("admission discovery: %+v %v", caps.Control, err)
	}
	topology := cluster.topology(cluster.east)
	target := v1.NodeAdmissionTarget{WorkerID: "new-maintenance-worker", CellID: "reserved-maintenance-cell", Zone: "isolated-zone"}
	command := v1.NodeAdmissionRequest{NodeAdmissionTarget: target, Confirm: target, RequestID: "verified-reservation"}
	restricted := management.connect("retarget")
	if _, err := restricted.NodeAdmission(ctx, management.scope, command); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("another control grant permitted Worker reservation: %v", err)
	}
	foreign := management.scope
	foreign.InstanceID = "different-instance"
	if _, err := client.NodeAdmission(ctx, foreign, command); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("different instance permitted Worker reservation: %v", err)
	}
	store := geometryAuthorityStore(cluster)
	if _, err := store.NodeAdmission(ctx, target.WorkerID); !errors.Is(err, authority.ErrNotFound) {
		t.Fatalf("rejected commands must leave no reservation: %v", err)
	}

	if os.Getenv("WF_STUDIO_ADMISSION_BROWSER") == "1" {
		encoded, err := json.Marshal(target)
		if err != nil {
			t.Fatal(err)
		}
		management.browserTopology(ctx, v1.NodeAdmissionAction, "reserves an exact Worker placement",
			[]string{"WF_STUDIO_ADMISSION_TARGET=" + string(encoded)}, func(rows []json.RawMessage) string {
				var entry struct {
					ID string `json:"eventId"`
					v1.ControlScope
					Principal, Action, Outcome string
					Admission                  v1.NodeAdmissionTarget
				}
				if len(rows) != 1 {
					t.Fatalf("expected one scoped admission audit, got %d", len(rows))
				}
				if err := json.Unmarshal(rows[0], &entry); err != nil || entry.ID == "" ||
					entry.ControlScope != management.scope || entry.Admission != target || entry.Principal != "admission-operator" ||
					entry.Action != v1.NodeAdmissionAction || entry.Outcome != "admitted" {
					t.Fatalf("incorrect admission audit: %+v %v", entry, err)
				}
				return entry.ID
			})
	}

	binary := filepath.Join(cluster.work, "wfctl-admission")
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, "./cmd/wfctl")
	build.Dir = "../.."
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build wfctl: %v %s", err, output)
	}
	scope := management.scope
	cli := exec.CommandContext(ctx, binary, "admin", v1.NodeAdmissionAction, "-runtime", management.origin,
		"-ca-file", management.ca, "-client-cert-file", management.clientCert, "-client-key-file", management.clientKey,
		"-token-file", management.tokens["admit"], "-world", string(scope.WorldID), "-space", string(scope.SpaceID),
		"-instance", scope.InstanceID, "-request-id", command.RequestID,
		"-worker", string(target.WorkerID), "-cell", string(target.CellID), "-zone", target.Zone,
		"-confirm-worker", string(target.WorkerID), "-confirm-cell", string(target.CellID), "-confirm-zone", target.Zone)
	out, err := cli.CombinedOutput()
	var accepted v1.NodeAdmissionReceipt
	if err != nil || json.Unmarshal(out, &accepted) != nil || accepted.ControlScope != scope ||
		accepted.NodeAdmissionTarget != target || accepted.RequestID != command.RequestID || accepted.Outcome != "admitted" {
		t.Fatalf("CLI did not reserve the reviewed Worker: %v %s", err, out)
	}
	if replay, err := client.NodeAdmission(ctx, scope, command); err != nil || replay != accepted {
		t.Fatalf("same Worker admission did not return the original reservation: %+v %v", replay, err)
	}
	conflict := command
	conflict.CellID, conflict.Confirm.CellID = "unexpected-cell", "unexpected-cell"
	if _, err := client.NodeAdmission(ctx, scope, conflict); !errors.Is(err, v1.ErrConflict) {
		t.Fatalf("same Worker ID admitted with another Cell: %v", err)
	}
	reservation, err := store.NodeAdmission(ctx, target.WorkerID)
	if err != nil || reservation != (mesh.NodeAdmission{NodeAddRequest: mesh.NodeAddRequest{
		Node: target.WorkerID, Cell: target.CellID, Zone: target.Zone,
	}}) {
		t.Fatalf("missing canonical persistent reservation: %+v %v", reservation, err)
	}

	address := "http://" + authorityAddresses(t, 1)[0]
	startGeometryWorker(cluster, "newly-admitted-worker", string(target.WorkerID), address, cluster.store)
	awaitStickyResizeReady(t, cluster, address, http.StatusServiceUnavailable)
	actual := cluster.topology(cluster.east)
	if actual.Version != topology.Version || !slices.Equal(actual.Assignments, topology.Assignments) {
		t.Fatalf("reserving a Worker altered active topology: %+v", actual)
	}
	t.Logf("real %s joined as a healthy unassigned Worker with reserved Cell %s; active topology version %d",
		target.WorkerID, target.CellID, actual.Version)
}

func TestProductionManagementWorkerAdmissionMatchesStickyLayout(t *testing.T) {
	for _, resize := range []bool{false, true} {
		name := "fixed"
		if resize {
			name = "resizable"
		}
		t.Run(name, func(t *testing.T) {
			cluster := startAuthorityCluster(t, func(config *mesh.Config) {
				configureLeaseFailover(config)
				config.DurableStickyOwnership, config.DurableStickyGeometry, config.DurableStickyResize = true, true, resize
				config.ScopedWorkIndex, config.RevisionedWorkIndex = true, true
				config.AdminToken = "isolated-sticky-admission-admin"
			})
			management := startTopologyControlManagement(cluster, cluster.store)
			client := management.connect("admit")
			caps, err := client.Capabilities(cluster.ctx)
			if err != nil {
				t.Fatal(err)
			}
			if slices.Contains(caps.Control, v1.NodeAdmissionAction) != resize {
				t.Fatalf("%s Sticky exposed incorrect admission capability: %+v", name, caps.Control)
			}
			target := v1.NodeAdmissionTarget{WorkerID: "new-sticky-placement", CellID: "next-sticky-cell"}
			command := v1.NodeAdmissionRequest{NodeAdmissionTarget: target, Confirm: target, RequestID: "sticky-layout"}
			caseReceipt, err := client.NodeAdmission(cluster.ctx, management.scope, command)
			if !resize {
				if !errors.Is(err, v1.ErrUnsupported) {
					t.Fatalf("fixed Sticky accepted a new reservation: %+v %v", caseReceipt, err)
				}
				return
			}
			if err != nil || caseReceipt.NodeAdmissionTarget != target || caseReceipt.Outcome != "admitted" {
				t.Fatalf("resizable Sticky rejected a new reservation: %+v %v", caseReceipt, err)
			}
			_, store := failoverStore(t, cluster.config, []string{cluster.store})
			record, err := store.NodeAdmission(cluster.ctx, target.WorkerID)
			if err != nil || record.Cell != target.CellID || record.Zone != "" || record.Retired {
				t.Fatalf("resizable Sticky canonical reservation: %+v %v", record, err)
			}
		})
	}
}
