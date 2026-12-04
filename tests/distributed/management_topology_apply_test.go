package distributed_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/internal/authority"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestProductionManagementPublishesAuthorizedDurableTopology(t *testing.T) {
	cluster := startGeometryCluster(t)
	management := startTopologyControlManagement(cluster, cluster.store)
	middle := "http://" + authorityAddresses(t, 1)[0]
	startGeometryWorker(cluster, "apply-geometry-middle", "middle", middle, cluster.store)
	store := geometryAuthorityStore(cluster)
	ctx := cluster.ctx
	operator := management.connect("apply")
	caps, err := operator.Capabilities(ctx)
	if err != nil || !slices.Equal(caps.Control, []string{v1.TopologyApplyAction}) {
		t.Fatalf("topology publication did not advertise its distinct access grant: %+v, %v", caps.Control, err)
	}
	id := cluster.spawn(cluster.west, "topology-apply-fixture", -10).Entity
	committed := haCommand(id, "topology-apply-seed", "stage", "seeded")
	cluster.awaitCommand(cluster.west, committed)
	timer := mesh.TimerRequest{ID: "topology-apply-timer", At: time.Now().UTC().Add(time.Hour),
		Command: haCommand(id, "", "stage", "scheduled").Command}
	if err := cluster.call(ctx, cluster.west, "/v2/timer", timer, nil); err != nil {
		t.Fatal(err)
	}
	before := failoverRecord(t, ctx, store, id)
	initial := cluster.topology(cluster.east)
	native := geometrySplitPlan(initial, "management-publish-geometry", -13)
	plan := v1.TopologyApplyPlan{ChangeID: native.ID, ExpectedVersion: native.ExpectedVersion}
	for _, a := range native.Assignments {
		plan.Assignments = append(plan.Assignments, v1.TopologyAssignment{Worker: a.Node, Cell: a.Cell, Bounds: a.Bounds, Zone: a.Zone})
	}
	command := v1.TopologyApplyRequest{Plan: plan, Confirm: plan}
	scope := management.scope
	for _, token := range []string{"retarget", "cancel", "viewer"} {
		if _, err := management.connect(token).TopologyApply(ctx, scope, command); !errors.Is(err, v1.ErrForbidden) {
			t.Fatalf("%s used a control grant for publication: %v", token, err)
		}
	}
	wrong := scope
	wrong.InstanceID += "-obsolete"
	if _, err := operator.TopologyApply(ctx, wrong, command); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("wrong instance reached publication: %v", err)
	}
	unconfirmed := command
	unconfirmed.Confirm.Assignments = slices.Clone(plan.Assignments)
	unconfirmed.Confirm.Assignments[0].Bounds.Max.X--
	if _, err := operator.TopologyApply(ctx, scope, unconfirmed); !errors.Is(err, v1.ErrBadQuery) {
		t.Fatalf("changed bounds passed confirmation: %v", err)
	}
	stale := plan
	stale.ExpectedVersion++
	if _, err := operator.TopologyApply(ctx, scope, v1.TopologyApplyRequest{Plan: stale, Confirm: stale}); !errors.Is(err, v1.ErrConflict) {
		t.Fatalf("a version that never existed was accepted: %v", err)
	}
	if row := failoverRecord(t, ctx, store, id); row.Revision != before.Revision {
		t.Fatalf("rejected publication changed the authoritative record: %+v", row)
	}

	binary := filepath.Join(cluster.work, "wfctl-topology-apply")
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, "./cmd/wfctl")
	build.Dir = "../.."
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build wfctl: %v %s", err, output)
	}
	input, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	planPath := management.write("publication.json", input)
	if os.Getenv("WF_STUDIO_TOPOLOGY_APPLY_BROWSER") == "1" {
		management.verifyPublicationInBrowser(plan, planPath)
	}
	cli := exec.CommandContext(ctx, binary, "admin", v1.TopologyApplyAction, "-runtime", management.origin,
		"-ca-file", management.ca, "-client-cert-file", management.clientCert, "-client-key-file", management.clientKey,
		"-token-file", management.tokens["apply"], "-world", string(scope.WorldID), "-space", string(scope.SpaceID),
		"-instance", scope.InstanceID, "-plan", planPath, "-confirm-plan", planPath)
	out, err := cli.CombinedOutput()
	if err != nil {
		t.Fatalf("wfctl topology publication: %v %s", err, out)
	}
	expected := v1.TopologyApplyReceipt{ControlScope: scope, ChangeID: plan.ChangeID,
		ExpectedVersion: initial.Version, TopologyVersion: initial.Version + 1, Outcome: "published"}
	var receipt v1.TopologyApplyReceipt
	if err := json.Unmarshal(out, &receipt); err != nil || receipt != expected {
		t.Fatalf("unexpected CLI receipt: %+v (%v)", receipt, err)
	}
	head, err := store.Topology(ctx)
	if err != nil || head.Version != receipt.TopologyVersion || head.ChangeID != receipt.ChangeID || len(head.Assignments) != len(native.Assignments) {
		t.Fatalf("receipt disagrees with the stored topology: %+v %v", head, err)
	}
	for _, assignment := range native.Assignments {
		if !slices.Contains(head.Assignments, assignment) {
			t.Fatalf("stored layout lacks reviewed assignment %+v", assignment)
		}
	}
	current, err := store.GetActive(ctx, id)
	if err != nil || current.Authority.Node != "middle" || current.Authority.Cell != "middle" ||
		current.Authority.Epoch != before.Authority.Epoch+1 || current.Fencing == "" || current.Fencing == before.Fencing ||
		len(current.Timers) != 1 || current.Timers[0].ID != timer.ID ||
		!current.Timers[0].At.Equal(timer.At) || string(current.State.Components["stage"].Data) != "seeded" {
		t.Fatalf("published topology did not preserve durable state and timer: %+v %v", current, err)
	}
	if _, err := store.Commit(ctx, mesh.Identity{Node: before.Authority.Node, Incarnation: before.Authority.Incarnation},
		before, authority.Update{State: before.State, Timers: before.Timers}); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("the former authority could write after publication: %v", err)
	}
	if replay, err := operator.TopologyApply(ctx, scope, command); err != nil || replay != expected {
		t.Fatalf("the exact plan failed to replay its durable result: %+v %v", replay, err)
	}
	if retained := failoverRecord(t, ctx, store, id); retained.Revision != current.Revision {
		t.Fatalf("topology replay rewrote the entity: %d -> %d", current.Revision, retained.Revision)
	}
	oldReceipt, err := operator.Receipt(ctx, scope.WorldID, scope.SpaceID, id, committed.ID)
	if err != nil || !oldReceipt.Found || oldReceipt.Outcome != "applied" {
		t.Fatalf("original command receipt was lost: %+v %v", oldReceipt, err)
	}
	t.Logf("formal publication %s committed topology version %d and moved entity %d to %s Epoch %d",
		head.ChangeID, head.Version, id, current.Authority.Node, current.Authority.Epoch)
}

func (f *topologyControlFixture) verifyPublicationInBrowser(plan v1.TopologyApplyPlan, planPath string) {
	t := f.cluster.t
	t.Helper()
	fingerprint, err := plan.Fingerprint()
	if err != nil {
		t.Fatal(err)
	}
	f.browserTopology(f.cluster.ctx, v1.TopologyApplyAction, "publishes a reviewed topology plan",
		[]string{"WF_STUDIO_TOPOLOGY_PLAN=" + planPath}, func(rows []json.RawMessage) string {
			var entry struct {
				ID                                   string `json:"eventId"`
				Action, Principal, Outcome, ChangeID string
				TopologyVersion                      uint64 `json:"topologyVersion,string"`
				ApplyTopology                        struct {
					ExpectedVersion uint64 `json:"expectedVersion,string"`
					PlanSHA256      string
					AssignmentCount int
				}
			}
			if len(rows) != 2 {
				t.Fatalf("expected original request and receipt lookup in the audit, got %d", len(rows))
			}
			ids := make([]string, 0, len(rows))
			for _, row := range rows {
				if err := json.Unmarshal(row, &entry); err != nil || entry.ID == "" ||
					entry.Action != v1.TopologyApplyAction || entry.Principal != "apply-operator" ||
					entry.Outcome != "published" || entry.ChangeID != plan.ChangeID ||
					entry.TopologyVersion != plan.ExpectedVersion+1 || entry.ApplyTopology.ExpectedVersion != plan.ExpectedVersion ||
					entry.ApplyTopology.PlanSHA256 != fingerprint || entry.ApplyTopology.AssignmentCount != len(plan.Assignments) {
					t.Fatalf("missing scoped publication audit: %+v %v", entry, err)
				}
				ids = append(ids, entry.ID)
			}
			if ids[0] == ids[1] {
				t.Fatal("the first publication and its receipt lookup share an audit event")
			}
			return strings.Join(ids, ",")
		})
}

func TestProductionManagementPublishesStickyGeometryWithoutMovingAuthority(t *testing.T) {
	cluster := startAuthorityCluster(t, func(config *mesh.Config) {
		configureLeaseFailover(config)
		config.AdminToken = "sticky-publication-native-test"
		config.DurableStickyOwnership, config.DurableStickyGeometry = true, true
		config.ScopedWorkIndex, config.RevisionedWorkIndex = true, true
	})
	management := startTopologyControlManagement(cluster, cluster.store)
	ctx := cluster.ctx
	_, store := failoverStore(t, cluster.config, []string{cluster.store})
	id := cluster.spawn(cluster.west, "sticky-authorized-publication", -8).Entity
	input := haCommand(id, "sticky-publication-seed", "phase", "retained")
	cluster.awaitCommand(cluster.west, input)
	timer := mesh.TimerRequest{ID: "sticky-publication-timer", At: time.Now().UTC().Add(time.Hour),
		Command: haCommand(id, "", "phase", "later").Command}
	if err := cluster.call(ctx, cluster.west, "/v2/timer", timer, nil); err != nil {
		t.Fatal(err)
	}
	before, placement, err := store.GetActivePlacement(ctx, id)
	if err != nil || placement.Cell != "west" {
		t.Fatalf("missing source placement: %+v %v", placement, err)
	}

	start := cluster.topology(cluster.east)
	plan := v1.TopologyApplyPlan{ChangeID: "sticky-approved-seam-change", ExpectedVersion: start.Version}
	for _, assignment := range start.Assignments {
		if assignment.Cell == "west" {
			assignment.Bounds.Max.X = -10
		} else {
			assignment.Bounds.Min.X = -10
		}
		plan.Assignments = append(plan.Assignments, v1.TopologyAssignment{Cell: assignment.Cell, Worker: assignment.Node,
			Bounds: assignment.Bounds, Zone: assignment.Zone})
	}
	request := v1.TopologyApplyRequest{Plan: plan, Confirm: plan}
	viewer := management.connect("viewer")
	if _, err := viewer.TopologyApply(ctx, management.scope, request); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("viewer was allowed to publish Sticky geometry: %v", err)
	}
	other := management.connect("retarget")
	if caps, err := other.Capabilities(ctx); err != nil || len(caps.Control) != 0 {
		t.Fatalf("atomic geometry advertised staged retargeting: %+v %v", caps.Control, err)
	}
	if os.Getenv("WF_STUDIO_TOPOLOGY_APPLY_BROWSER") == "1" {
		source, err := json.Marshal(plan)
		if err != nil {
			t.Fatal(err)
		}
		management.verifyPublicationInBrowser(plan, management.write("sticky-publication.json", source))
	}
	published, err := management.api.TopologyApply(ctx, management.scope, request)
	if err != nil || published.ChangeID != plan.ChangeID || published.TopologyVersion != start.Version+1 {
		t.Fatalf("publish the reviewed Sticky bounds: %+v %v", published, err)
	}
	after, newPlacement, err := store.GetActivePlacement(ctx, id)
	if err != nil || !reflect.DeepEqual(after, before) || newPlacement.Cell != "east" ||
		newPlacement.GeometryVersion != start.EffectiveGeometryVersion()+1 || newPlacement.TopologyRevision <= placement.TopologyRevision {
		t.Fatalf("Sticky authority, timer, or canonical state changed: %+v %+v %v", after, newPlacement, err)
	}
	if result := cluster.awaitCommand(cluster.west, input); result != before.Authority {
		t.Fatalf("the original command did not retain Sticky authority: %+v", result)
	}
	replay, err := management.api.TopologyApply(ctx, management.scope, request)
	if err != nil || replay != published || cluster.topology(cluster.east).Version != published.TopologyVersion {
		t.Fatalf("Sticky publication replay changed topology: %+v %v", replay, err)
	}
	waitFor(t, ctx, "reported Sticky geometry and independent authority", func(ctx context.Context) error {
		row, err := management.api.Entity(ctx, management.scope.WorldID, management.scope.SpaceID, id)
		if err != nil {
			return err
		}
		if row.SpatialCell != "east" || row.Entity.AuthorityWorker != "west" || row.Epoch != before.Authority.Epoch {
			return fmt.Errorf("Management projection has different scope or authority: %+v", row)
		}
		return nil
	})
	t.Logf("published Sticky geometry version %d with %s spatial placement and %s authority at Epoch %d",
		published.TopologyVersion, newPlacement.Cell, after.Authority.Node, after.Authority.Epoch)
}
