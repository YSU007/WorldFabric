package distributed_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestStudioManagementCapturesBatchedSpatialMovement(t *testing.T) {
	for _, tc := range []struct {
		name      string
		delegated bool
		committer foundation.NodeID
	}{
		{name: "source-value-cas", committer: "west"},
		{name: "target-finalize", delegated: true, committer: "east"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := startAuthorityCluster(t, func(config *mesh.Config) {
				config.TickInterval = 2 * time.Second
				config.DurableHandoffBatch = true
				config.DurableTargetCommit = tc.delegated
				config.ScopedWorkIndex = true
				config.RevisionedWorkIndex = true
			})
			addresses := authorityAddresses(t, 2)
			c.westProcess.stop()
			c.eastProcess.stop()
			c.eastProcess = c.startWorkerAtStore("east-batch-events", "east", c.store, "-management-listen", addresses[1])
			c.westProcess = c.startWorkerAtStore("west-batch-events", "west", c.store, "-management-listen", addresses[0])
			clients := make(map[foundation.NodeID]*v1.Client, 2)
			for i, node := range []foundation.NodeID{"west", "east"} {
				client, err := v1.NewClient("http://"+addresses[i], c.client)
				if err != nil {
					t.Fatal(err)
				}
				clients[node] = client
			}
			store := geometryAuthorityStore(c)
			var entities [4]mesh.Authority
			for i := range entities {
				spec := entity.Spec{Kind: "native-batch-crossing", Position: foundation.Vec2{X: -1, Y: float64(i)}, Velocity: foundation.Vec2{X: 1}}
				if err := c.call(c.ctx, c.west, "/v1/spawn", spec, &entities[i]); err != nil {
					t.Fatal(err)
				}
			}
			east := foundation.Bounds{Min: foundation.Vec2{}, Max: foundation.Vec2{X: 32, Y: 32}}
			waitFor(t, c.ctx, "the live East view publishes the committed cohort", func(ctx context.Context) error {
				var views []entity.View
				if err := c.call(ctx, c.east, "/v1/query", east, &views); err != nil {
					return err
				}
				if len(views) != len(entities) {
					return fmt.Errorf("waiting for cohort views: %+v", views)
				}
				return nil
			})
			var commitRevision int64
			for _, original := range entities {
				row, err := store.GetActive(c.ctx, original.Entity)
				if err != nil || row.Migration == nil || row.Authority.Node != "east" || row.Authority.Epoch != original.Epoch+1 ||
					(row.Migration.TickFinalizeMembers == len(entities)) != tc.delegated {
					t.Fatalf("cohort did not exercise %s: %+v %v", tc.name, row, err)
				}
				revision := managedSpatialCrossing(t, c, clients[tc.committer], store, tc.committer, row)
				method := "batch_activation_notice"
				if tc.delegated {
					method = "target_batch_finalize"
				}
				requireHandoffActivation(c, clients["east"], row, method)
				if commitRevision != 0 && revision != commitRevision {
					t.Fatalf("member %d committed at revision %d, cohort committed at %d", original.Entity, revision, commitRevision)
				}
				commitRevision = revision
			}
			for node, client := range clients {
				var expected uint64
				if node == tc.committer {
					expected = uint64(len(entities))
				}
				requireStudioHandoffCounters(t, c, client, string(node), expected, 0)
			}
			t.Logf("%s published four native crossings and outcomes at the single canonical revision %d", tc.committer, commitRevision)
			runStudioHandoffBrowser(c, addresses, entities[0].Entity, store, tc.delegated, "")
		})
	}
}

func managedSpatialCrossing(t *testing.T, c *authorityCluster, client *v1.Client, store *authority.Store,
	committer foundation.NodeID, row authority.Record,
) int64 {
	t.Helper()
	migration := row.Migration
	proof, err := store.InspectMigration(c.ctx, row.Authority.Entity, migration.ID)
	if err != nil || proof.Evidence != authority.MigrationEvidenceTerminal || proof.Revision <= 0 {
		t.Fatalf("missing committed migration proof: %+v %v", proof, err)
	}
	query := v1.EventQuery{World: c.config.World, Space: c.config.Space, Entity: row.Authority.Entity,
		Worker: committer, MigrationID: migration.ID, Type: "spatial.cell.changed"}
	page, err := client.Events(c.ctx, query)
	if err != nil || len(page.Events) != 1 {
		t.Fatalf("expected exactly one native spatial event: %+v %v", page, err)
	}
	event := page.Events[0]
	payload, ok := event.Payload.(map[string]any)
	if !ok || event.EventOrigin != v1.NativeRuntimeEvent || event.CellID != "east" || event.WorkerID != committer ||
		event.Epoch != row.Authority.Epoch || event.StateVersion != migration.Destination.Version ||
		payload["previousCell"] != "west" || payload["targetCell"] != "east" || payload["authorityCell"] != "east" ||
		payload["revision"] != strconv.FormatInt(proof.Revision, 10) {
		t.Fatalf("spatial event diverges from the committed migration: %+v", event)
	}
	query.Type = "entity.state.changed"
	changing, err := client.Events(c.ctx, query)
	if err != nil || len(changing.Events) != 1 {
		t.Fatalf("expected exactly one native state event for this movement: %+v %v", changing, err)
	}
	state := changing.Events[0]
	values, ok := state.Payload.(map[string]any)
	if !ok || state.EventOrigin != v1.NativeRuntimeEvent || state.CellID != event.CellID ||
		state.WorkerID != committer || state.Epoch != event.Epoch || state.StateVersion != event.StateVersion ||
		values["previousStateVersion"] != strconv.FormatUint(uint64(state.StateVersion)-1, 10) ||
		values["viewVersion"] != strconv.FormatUint(uint64(migration.Destination.ViewVersion), 10) ||
		values["revision"] != payload["revision"] {
		t.Fatalf("state and spatial evidence diverged from canonical movement: %+v / %+v", state, event)
	}
	return proof.Revision
}

func runStudioHandoffBrowser(c *authorityCluster, addresses []string, entityID foundation.EntityID, store *authority.Store,
	delegated bool, timer string,
) {
	if os.Getenv("WF_STUDIO_HANDOFF_BROWSER") != "1" {
		return
	}
	t := c.t
	t.Helper()
	row, err := store.GetActive(c.ctx, entityID)
	if err != nil || row.Migration == nil {
		t.Fatalf("load committed handoff for browser: %+v %v", row, err)
	}
	proof, err := store.InspectMigration(c.ctx, entityID, row.Migration.ID)
	if err != nil || proof.Revision <= 0 || proof.Evidence != authority.MigrationEvidenceTerminal {
		t.Fatalf("missing terminal revision for browser: %+v %v", proof, err)
	}
	runStudioMotionBrowser(c, addresses, "shows committed batch or timer handoff",
		"WF_STUDIO_HANDOFF_MIGRATION="+row.Migration.ID, "WF_STUDIO_HANDOFF_ENTITY="+strconv.FormatUint(uint64(entityID), 10),
		"WF_STUDIO_HANDOFF_EPOCH="+strconv.FormatUint(uint64(row.Authority.Epoch), 10),
		"WF_STUDIO_HANDOFF_REVISION="+strconv.FormatInt(proof.Revision, 10),
		"WF_STUDIO_HANDOFF_DELEGATED="+strconv.FormatBool(delegated), "WF_STUDIO_HANDOFF_TIMER="+timer)
}

func runStudioMotionBrowser(c *authorityCluster, addresses []string, testName string, environment ...string) {
	t := c.t
	t.Helper()
	root, origin := startStudioBrowserWorkspace(c, addresses...)
	web := filepath.Join(root, "web/studio")
	browser := exec.CommandContext(c.ctx, "node", filepath.Join(web, "node_modules/@playwright/test/cli.js"),
		"test", "--reporter=line", "--grep", testName)
	browser.Dir = web
	browser.Env = append(os.Environ(), "WF_STUDIO_HANDOFF_ORIGIN="+origin)
	browser.Env = append(browser.Env, environment...)
	output, err := browser.CombinedOutput()
	if err != nil {
		t.Fatalf("real Chromium: %v\n%s", err, output)
	}
	t.Logf("real Chromium: %s", output)
}
