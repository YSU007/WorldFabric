package distributed_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/runtimeevents"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeStickyAuthorityOffloadPreservesGeometryAndTimers(t *testing.T) {
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.DurableStickyOwnership = true
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		config.AdminToken = "sticky-offload-admin-fixture"
	})
	c.westProcess.stop()
	c.eastProcess.stop()
	addresses := authorityAddresses(t, 2)
	for i, node := range []foundation.NodeID{"west", "east"} {
		c.startWorkerAtStore("sticky-offload-observed-"+string(node), node, c.store,
			"-management-listen", addresses[i], "-management-traces")
	}
	apis := make([]*v1.Client, 2)
	for i, address := range addresses {
		api, err := v1.NewClient("http://"+address, c.client)
		if err != nil {
			t.Fatal(err)
		}
		apis[i] = api
	}
	_, store := failoverStore(t, c.config, []string{c.store})
	layout := c.topology(c.west)
	position := foundation.Vec2{X: -12, Y: 1}
	spec := entity.Spec{Kind: "sticky-offload", Position: position, Components: map[string]entity.Component{
		"public": {Public: true, Data: []byte("ready")}, "private": {Data: []byte("preserved")},
	}}
	var initial mesh.Authority
	if err := c.call(c.ctx, c.west, "/v1/spawn", spec, &initial); err != nil {
		t.Fatal(err)
	}
	requireAuthority(t, initial, initial.Entity, "west", 1)
	timer := mesh.TimerRequest{ID: "sticky-offload-scheduled", At: time.Now().UTC().Add(time.Hour),
		Command: haCommand(initial.Entity, "unused", "event", "once").Command}
	if err := c.call(c.ctx, c.west, "/v2/timer", timer, nil); err != nil {
		t.Fatal(err)
	}
	original, westPlacement, err := store.GetActivePlacement(c.ctx, initial.Entity)
	if err != nil || westPlacement.Cell != "west" || len(original.Timers) != 1 {
		t.Fatalf("fixture did not persist a west entity and timer: %+v %+v %v", original, westPlacement, err)
	}

	request := mesh.AuthorityOffloadRequest{MigrationID: "explicit-west-to-east", Entity: initial.Entity,
		SourceEpoch: initial.Epoch, TargetNode: "east", TargetCell: "east"}
	if err := c.call(c.ctx, c.east, mesh.AuthorityOffloadPath, request, nil); !httpStatus(err, http.StatusUnauthorized) {
		t.Fatalf("client credential obtained administrative offload: %v", err)
	}

	// The east ingress routes to the west authority. Discard the successful
	// real response to model an administrator repeating an indeterminate call.
	var discarded mesh.AuthorityOffloadResult
	dropped := false
	client := *c.client
	client.Transport = guardedInputTransport{
		RoundTripper: c.client.Transport,
		afterResponse: func(r *http.Request, response *http.Response) error {
			if r.URL.Path != mesh.AuthorityOffloadPath || response.StatusCode != http.StatusOK || dropped {
				return nil
			}
			if err := json.NewDecoder(response.Body).Decode(&discarded); err != nil {
				return err
			}
			dropped = true
			return io.ErrUnexpectedEOF
		},
	}
	if err := mesh.Call(c.ctx, &client, c.east, mesh.AuthorityOffloadPath, c.config.AdminToken, request, nil); !dropped ||
		!errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("first offload did not lose an actual acknowledged result: dropped=%t err=%v", dropped, err)
	}
	replayed := requireNativeOffload(t, c, c.west, request)
	if replayed != discarded || replayed.Stage != mesh.OffloadCommitted || replayed.TargetEpoch != initial.Epoch+1 ||
		replayed.GeometryVersion != layout.EffectiveGeometryVersion() ||
		replayed.Source.Node != "west" || replayed.Target.Node != "east" ||
		replayed.SourceCell != "west" || replayed.Revision <= 0 {
		t.Fatalf("offload stamp did not report the original outcome: first=%+v retry=%+v", discarded, replayed)
	}
	evidence, err := store.InspectMigration(c.ctx, initial.Entity, authority.OffloadMigrationID(request.MigrationID))
	if err != nil || evidence.Evidence != authority.MigrationEvidenceTerminal || evidence.Revision != replayed.Revision {
		t.Fatalf("reserved canonical migration ID did not preserve its terminal stamp: %+v %v", evidence, err)
	}
	arrived, physical, err := store.GetActivePlacement(c.ctx, initial.Entity)
	if err != nil || physical != westPlacement || arrived.Authority.Node != "east" || arrived.Authority.Cell != "east" ||
		arrived.Authority.Epoch != replayed.TargetEpoch || arrived.Fencing == original.Fencing ||
		!reflect.DeepEqual(arrived.State, original.State) || !reflect.DeepEqual(arrived.Timers, original.Timers) {
		t.Fatalf("authority-only move altered placement, state or timers: %+v %+v %v", arrived, physical, err)
	}

	committedTrace := verifyObservedOffload(t, c, apis, replayed, true)
	if os.Getenv("WF_STUDIO_HANDOFF_BROWSER") == "1" {
		runStudioMotionBrowser(c, addresses, "shows an authority-only handoff",
			"WF_STUDIO_HANDOFF_MIGRATION="+authority.OffloadMigrationID(request.MigrationID),
			"WF_STUDIO_HANDOFF_ENTITY="+strconv.FormatUint(uint64(request.Entity), 10),
			"WF_STUDIO_HANDOFF_REVISION="+strconv.FormatInt(replayed.Revision, 10),
			"WF_STUDIO_HANDOFF_TRACE="+committedTrace)
	}
	selection := foundation.Bounds{Min: foundation.Vec2{X: -13, Y: 0}, Max: foundation.Vec2{X: -11, Y: 2}}
	waitFor(t, c.ctx, "west spatial query sees east authority without duplicate or private data", func(ctx context.Context) error {
		var views []entity.View
		if err := c.call(ctx, c.west, "/v1/query", selection, &views); err != nil {
			return err
		}
		if len(views) != 1 || views[0].ID != initial.Entity || views[0].Position != position ||
			string(views[0].Components["public"]) != "ready" || views[0].Components["private"] != nil {
			return fmt.Errorf("unexpected projected views %+v", views)
		}
		frameRequest := mesh.ReplicaRequest{Bounds: selection, TopologyVersion: layout.Version}
		var oldFrame mesh.ReplicaFrame
		if err := mesh.Call(ctx, c.client, c.west, "/internal/v1/replica", c.config.Secret,
			frameRequest, &oldFrame); err != nil {
			return err
		}
		if len(oldFrame.Changes) != 0 {
			return fmt.Errorf("previous authority still serves a real entity: %+v", oldFrame)
		}
		var frame mesh.ReplicaFrame
		if err := mesh.Call(ctx, c.client, c.east, "/internal/v1/replica", c.config.Secret,
			frameRequest, &frame); err != nil {
			return err
		}
		if len(frame.Changes) != 1 || frame.Changes[0].ID != initial.Entity || frame.Changes[0].Replica == nil ||
			frame.Changes[0].Replica.Owner != "east" || frame.Changes[0].Replica.Epoch != arrived.Authority.Epoch {
			return fmt.Errorf("east did not serve physically west state: %+v", frame)
		}
		return nil
	})

	stale := mesh.RoutedCommandV2{Authority: original.Authority, Fencing: original.Fencing,
		Request: haCommand(initial.Entity, "old-offload-writer", "forbidden", "stale")}
	if err := mesh.Call(c.ctx, c.client, c.west, "/internal/v2/command", c.config.Secret, stale, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("old but live Worker wrote after offload: %v", err)
	}
	old := mesh.Identity{Node: original.Authority.Node, Incarnation: original.Authority.Incarnation}
	if _, err := store.Commit(c.ctx, old, original, authority.Update{State: original.State}); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("durable commit did not fence the old authority: %v", err)
	}
	bad := request
	bad.MigrationID = "another-with-old-source-epoch"
	if err := c.adminCall(c.ctx, c.east, mesh.AuthorityOffloadPath, bad, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("new request with obsolete source epoch was accepted: %v", err)
	}

	// The permanent stamp remains the result after a later offload replaces
	// the canonical Migration field with a different intent.
	back := mesh.AuthorityOffloadRequest{MigrationID: "explicit-east-to-west", Entity: initial.Entity,
		SourceEpoch: arrived.Authority.Epoch, TargetNode: "west", TargetCell: "west"}
	c.eastProxy.rejectOffloadRelay.Store(true)
	if err := c.adminCall(c.ctx, c.west, mesh.AuthorityOffloadPath, back, nil); !httpStatus(err, http.StatusNotImplemented) {
		t.Fatalf("unupgraded source did not fail closed: %v", err)
	}
	c.eastProxy.rejectOffloadRelay.Store(false)
	if _, err := store.InspectMigration(c.ctx, initial.Entity, authority.OffloadMigrationID(back.MigrationID)); !errors.Is(err, authority.ErrNotFound) {
		t.Fatalf("missing source endpoint consumed the operation: %v", err)
	}
	returned := requireNativeOffload(t, c, c.west, back)
	if returned.Stage != mesh.OffloadCommitted || returned.TargetEpoch != arrived.Authority.Epoch+1 {
		t.Fatalf("second offload did not install a new epoch: %+v", returned)
	}
	if again := requireNativeOffload(t, c, c.east, request); again != replayed {
		t.Fatalf("earlier offload no longer replays its original terminal stamp: %+v", again)
	}
	for _, changed := range []mesh.AuthorityOffloadRequest{
		{MigrationID: request.MigrationID, Entity: request.Entity, SourceEpoch: request.SourceEpoch + 1,
			TargetNode: request.TargetNode, TargetCell: request.TargetCell},
		{MigrationID: request.MigrationID, Entity: request.Entity, SourceEpoch: request.SourceEpoch,
			TargetNode: "west", TargetCell: "west"},
		{MigrationID: request.MigrationID, Entity: request.Entity, SourceEpoch: request.SourceEpoch,
			TargetNode: request.TargetNode, TargetCell: "west"},
	} {
		if err := c.adminCall(c.ctx, c.east, mesh.AuthorityOffloadPath, changed, nil); !httpStatus(err, http.StatusConflict) {
			t.Fatalf("migration ID accepted mismatched input %+v: %v", changed, err)
		}
	}

	// A target that refuses Ready produces one terminal abort. Reusing that
	// same ID after the target returns must never start a second attempt.
	refused := request
	refused.MigrationID, refused.SourceEpoch = "explicit-ready-refused", returned.TargetEpoch
	c.eastProxy.rejectOffloadReady.Store(true)
	aborted := requireNativeOffload(t, c, c.east, refused)
	c.eastProxy.rejectOffloadReady.Store(false)
	if aborted.Stage != mesh.OffloadAborted || requireNativeOffload(t, c, c.west, refused) != aborted {
		t.Fatalf("aborted migration ID did not retain a permanent outcome: %+v", aborted)
	}
	verifyObservedOffload(t, c, apis, aborted, false)
	final, placement, err := store.GetActivePlacement(c.ctx, initial.Entity)
	if err != nil || final.Authority.Node != "west" || final.Authority.Epoch != returned.TargetEpoch ||
		placement != westPlacement || !reflect.DeepEqual(final.State, original.State) ||
		!reflect.DeepEqual(final.Timers, original.Timers) || !reflect.DeepEqual(layout, c.topology(c.east)) {
		t.Fatalf("offload or abort modified authority unexpectedly, geometry, state or timers: %+v %+v %v", final, placement, err)
	}
}

func requireNativeOffload(t *testing.T, c *authorityCluster, ingress string, request mesh.AuthorityOffloadRequest) mesh.AuthorityOffloadResult {
	t.Helper()
	var result mesh.AuthorityOffloadResult
	if err := c.adminCall(c.ctx, ingress, mesh.AuthorityOffloadPath, request, &result); err != nil {
		t.Fatalf("offload %s: %v", request.MigrationID, err)
	}
	if result.AuthorityOffloadRequest != request {
		t.Fatalf("offload returned the wrong request: %+v", result)
	}
	return result
}

func verifyObservedOffload(t *testing.T, c *authorityCluster, apis []*v1.Client, result mesh.AuthorityOffloadResult, committed bool) string {
	t.Helper()
	migration := authority.OffloadMigrationID(result.MigrationID)
	query := v1.EventQuery{World: c.config.World, Space: c.config.Space, Entity: result.Entity, MigrationID: migration}
	events := map[string]v1.Event{}
	var trace string
	waitFor(t, c.ctx, "native Sticky offload and terminal receipt", func(ctx context.Context) error {
		clear(events)
		var activated, failed bool
		for _, api := range apis {
			page, err := api.Events(ctx, query)
			if err != nil {
				return err
			}
			if len(page.Gap) != 0 {
				t.Fatalf("unexpected offload capture gap: %+v", page.Gap)
			}
			for _, event := range page.Events {
				payload, _ := event.Payload.(map[string]any)
				if payload["authorityOnly"] != true || event.CorrelationID != migration ||
					event.EventOrigin != v1.NativeRuntimeEvent || event.MigrationID != migration {
					t.Fatalf("authority-only offload lost its source or semantics: %+v", event)
				}
				switch event.Type {
				case runtimeevents.HandoffStage:
					stage, _ := payload["stage"].(string)
					if stage == "" || events[stage].ID != "" {
						t.Fatalf("offload phase was missing or repeated: %+v", event)
					}
					events[stage] = event
				case runtimeevents.ActivationConfirmed:
					if event.SourceID != string(result.Target.Node) || event.Epoch != result.TargetEpoch {
						t.Fatalf("incorrect authority activation: %+v", event)
					}
					activated = true
				case runtimeevents.HandoffReadyFailed:
					failed = true
				default:
					t.Fatalf("offload unexpectedly advertised a spatial move or different event: %+v", event)
				}
			}
		}
		expected := []string{"PREPARING", "FROZEN", "TRANSFERRING", "ABORTED"}
		if committed {
			expected = []string{"PREPARING", "FROZEN", "TRANSFERRING", "TARGET_READY", "COMMITTING", "COMMITTED", "FORWARDING"}
			if !activated {
				return errors.New("waiting for the real target activation")
			}
			if failed {
				t.Fatal("successful offload recorded a failed Ready")
			}
		} else if activated || !failed {
			t.Fatalf("aborted offload activation=%t Ready failure=%t", activated, failed)
		}
		if len(events) != len(expected) {
			return fmt.Errorf("complete offload stages %v", events)
		}
		var previous int64
		for _, stage := range expected {
			event, ok := events[stage]
			if !ok {
				return fmt.Errorf("awaiting phase %s: %v", stage, events)
			}
			payload := event.Payload.(map[string]any)
			if payload["source"] != string(result.Source.Node) || payload["target"] != string(result.Target.Node) {
				t.Fatalf("offload phase disagrees with authoritative endpoints: %+v", event)
			}
			revision, err := strconv.ParseInt(fmt.Sprint(payload["revision"]), 10, 64)
			if err != nil || revision <= previous {
				t.Fatalf("offload stage order disagreed with durable revisions: %d then %d, %v", previous, revision, err)
			}
			previous = revision
			if stage == string(result.Stage) {
				trace = event.TraceID
				if revision != result.Revision || trace == "" {
					t.Fatalf("terminal offload event does not carry the receipt revision and Trace: %+v", event)
				}
			}
		}
		return nil
	})
	sourceIndex := slices.Index([]foundation.NodeID{"west", "east"}, result.Source.Node)
	if sourceIndex < 0 {
		t.Fatalf("terminal offload refers to unknown fixture source %s", result.Source.Node)
	}
	report, err := apis[sourceIndex].Trace(c.ctx, v1.TraceQuery{World: query.World, Space: query.Space, TraceID: trace})
	if err != nil || report.TraceID != trace || len(report.Spans) == 0 {
		t.Fatalf("terminal offload has no real local Trace: %d spans, %v", len(report.Spans), err)
	}
	t.Logf("native authority-only %s matched terminal revision %d and %d retained spans", result.Stage, result.Revision, len(report.Spans))
	return trace
}
