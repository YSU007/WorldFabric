package distributed_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeStickyMotionPagesCrossRecoverAndOffload(t *testing.T) {
	testNativeStickyMotionPagesCrossRecoverAndOffload(t, false, false)
}

func TestNativeStickyMotionPagesMarkerDeltaCrossRecoverAndOffload(t *testing.T) {
	testNativeStickyMotionPagesCrossRecoverAndOffload(t, true, false)
}

func TestNativeGuardedStickyMotionPagesCaptureCrossing(t *testing.T) {
	testNativeStickyMotionPagesCrossRecoverAndOffload(t, true, true)
}

func testNativeStickyMotionPagesCrossRecoverAndOffload(t *testing.T, markerDelta, guarded bool) {
	t.Helper()
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.DurableStickyOwnership, config.ScopedWorkIndex, config.StickyMotionPages = true, true, true
		config.RevisionedWorkIndex, config.StickyMotionMarkerDelta = markerDelta, markerDelta
		setGuardedMotionPageV2(config, guarded)
		config.CacheMaxAge = 35 * time.Millisecond
		config.AdminToken = "sticky-motion-pages-native-admin"
	})
	ctx, cancel := context.WithTimeout(c.ctx, 45*time.Second)
	defer cancel()
	endpoints := authorityAddresses(t, 2)
	managementAddress, opsAddress := endpoints[0], endpoints[1]
	c.westProcess.stop()
	c.westProcess = c.startWorkerAtStore("west-pages-with-management", "west", c.store,
		"-management-listen", managementAddress, "-management-traces", "-ops-listen", opsAddress)
	management, err := v1.NewClient("http://"+managementAddress, c.client)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, ctx, "page-backed Worker management", func(ctx context.Context) error {
		_, err := management.Capabilities(ctx)
		return err
	})
	kv, _ := failoverStore(t, c.config, []string{c.store})
	topology := c.topology(c.west)
	namespace := authority.Namespace(c.config.World, c.config.Space)
	store, err := authority.OpenExistingMotionPageTopology(ctx, kv, namespace)
	if err != nil {
		t.Fatal(err)
	}
	prefix := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(namespace)) + "/"
	spec := entity.Spec{Kind: "native-motion-page", Position: foundation.Vec2{X: -0.04},
		Components: map[string]entity.Component{
			"public":  {Public: true, Data: []byte("mesh-public")},
			"private": {Data: []byte("stored-only")},
		}}
	if guarded {
		spec.Position.X = -0.3
	}
	var original mesh.Authority
	if err := c.call(ctx, c.west, "/v1/spawn", spec, &original); err != nil {
		t.Fatal(err)
	}
	requireAuthority(t, original, original.Entity, "west", 1)
	baseKey := prefix + fmt.Sprintf("motion-records/v1/%x", uint64(original.Entity))
	pageKey := func(node foundation.NodeID) string {
		return prefix + "motion-pages/v1/" + base64.RawURLEncoding.EncodeToString([]byte(node)) +
			fmt.Sprintf("/%x", (uint64(original.Entity)-1)/128)
	}
	readBase := func(revision int64) authority.Record {
		t.Helper()
		row, found := historicalMotionPageKey(t, c, ctx, baseKey, revision)
		if !found {
			t.Fatal("missing physical base row")
		}
		var record authority.Record
		if err := json.Unmarshal(row.Data, &record); err != nil {
			t.Fatal(err)
		}
		record.Revision = row.Revision
		return record
	}

	timer := mesh.TimerRequest{ID: "page-mover-pending", At: time.Now().UTC().Add(time.Hour),
		Command: haCommand(original.Entity, "unused", "timer", "retain-across-move").Command}
	if err := c.call(ctx, c.east, "/v2/timer", timer, nil); err != nil {
		t.Fatal(err)
	}
	velocity := mesh.CommandRequest{ID: "page-mover-velocity", Command: entity.Command{
		Target: original.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 1},
	}}
	requireAuthority(t, c.awaitCommand(c.east, velocity), original.Entity, "west", original.Epoch)
	awaitEastPosition := func(owner foundation.NodeID, after float64, epoch foundation.Epoch) authority.Record {
		t.Helper()
		var observed authority.Record
		waitFor(t, ctx, "authoritative page-backed movement on "+string(owner), func(ctx context.Context) error {
			record, placement, err := store.GetActivePlacement(ctx, original.Entity)
			if err != nil {
				return err
			}
			if record.Authority.Node != owner || record.Authority.Epoch != epoch ||
				placement.Cell != "east" || record.State.Position.X <= after ||
				placement.GeometryVersion != topology.EffectiveGeometryVersion() {
				return fmt.Errorf("waiting for east placement with %s authority at epoch %d: %g %+v %+v",
					owner, epoch, record.State.Position.X, record.Authority, placement)
			}
			page, found := historicalMotionPageKey(t, c, ctx, pageKey(owner), record.Revision)
			if !found || page.Revision != record.Revision {
				return fmt.Errorf("movement is visible but does not yet come from an owner page at revision %d", record.Revision)
			}
			observed = record
			return nil
		})
		return observed
	}
	awaitEastView := func(minimum authority.Record, publicKey, value string) {
		t.Helper()
		bounds := foundation.Bounds{Min: foundation.Vec2{X: 0, Y: -1}, Max: foundation.Vec2{X: 32, Y: 1}}
		waitFor(t, ctx, "east AOI reads one public page-backed view", func(ctx context.Context) error {
			var views []entity.View
			if err := c.call(ctx, c.east, "/v1/query", bounds, &views); err != nil {
				return err
			}
			if len(views) != 1 || views[0].ID != minimum.Authority.Entity ||
				views[0].Position.X < minimum.State.Position.X || views[0].Position.Y != 0 ||
				views[0].Version < minimum.State.ViewVersion || string(views[0].Components[publicKey]) != value ||
				views[0].Components["private"] != nil {
				return fmt.Errorf("east received stale, duplicate or unauthorized view: %+v", views)
			}
			return nil
		})
	}

	crossed := awaitEastPosition("west", 0.05, original.Epoch)
	seed := readBase(crossed.Revision)
	firstPage, found := historicalMotionPageKey(t, c, ctx, pageKey("west"), crossed.Revision)
	if !found || firstPage.Revision != crossed.Revision || seed.Revision >= firstPage.Revision ||
		seed.State.Position != spec.Position || crossed.Authority != original || crossed.Fencing != seed.Fencing ||
		crossed.State.Version <= seed.State.Version || crossed.State.ViewVersion <= seed.State.ViewVersion ||
		crossed.Migration != nil || len(crossed.Timers) != 1 {
		t.Fatalf("Tick crossing did not use durable overlay with stationary base and sticky authority: page=%+v base=%+v live=%+v", firstPage, seed, crossed)
	}
	query := v1.EventQuery{World: c.config.World, Space: c.config.Space, Worker: "west", Entity: original.Entity, Type: "spatial.cell.changed"}
	var verifiedCrossingRevision int64
	waitFor(t, ctx, "one native Sticky Tick crossing at the acknowledged page revision", func(ctx context.Context) error {
		page, err := management.Events(ctx, query)
		if err != nil {
			return err
		}
		if len(page.Events) != 1 {
			return fmt.Errorf("expected a single native crossing, got %+v", page)
		}
		event := page.Events[0]
		payload, ok := event.Payload.(map[string]any)
		encoded, _ := payload["revision"].(string)
		revision, versionErr := strconv.ParseInt(encoded, 10, 64)
		if !ok || versionErr != nil || event.EventOrigin != v1.NativeRuntimeEvent || event.SourceID != "west" ||
			event.EntityID != original.Entity || event.CellID != "east" || event.Epoch != original.Epoch ||
			event.StateVersion <= seed.State.Version || event.StateVersion > crossed.State.Version ||
			event.TopologyVersion != topology.Version || event.MigrationID != "" || event.CommandID != "" ||
			event.TraceID == "" || event.SpanID == "" ||
			payload["authority"] != "west" || payload["authorityCell"] != "west" ||
			payload["previousCell"] != "west" || payload["targetCell"] != "east" {
			return fmt.Errorf("crossing misreported actual placement, authority, or provenance: %+v", event)
		}
		physical, found := historicalMotionPageKey(t, c, ctx, pageKey("west"), revision)
		if !found || physical.Revision != revision || revision <= seed.Revision || revision > crossed.Revision {
			return fmt.Errorf("crossing was not tied to the acknowledged motion page: %+v event revision %d", physical, revision)
		}
		verifiedCrossingRevision = revision
		return nil
	})
	if markerDelta && os.Getenv("WF_STUDIO_HANDOFF_BROWSER") == "1" {
		runStudioMotionBrowser(c, []string{managementAddress}, "shows native Sticky page motion",
			"WF_STUDIO_HANDOFF_ENTITY="+strconv.FormatUint(uint64(original.Entity), 10),
			"WF_STUDIO_HANDOFF_EPOCH="+strconv.FormatUint(uint64(original.Epoch), 10),
			"WF_STUDIO_HANDOFF_REVISION="+strconv.FormatInt(verifiedCrossingRevision, 10))
	}
	awaitEastView(crossed, "public", "mesh-public")
	if guarded {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+opsAddress+"/metrics", nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := c.client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		sample, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
		const applied = "dwe_world_motion_page_guard_batches_total{outcome=\"applied\"} "
		_, after, present := strings.Cut(string(sample), applied)
		rows := strings.Fields(after)
		if err != nil || response.StatusCode != http.StatusOK || !present || len(rows) == 0 {
			t.Fatalf("missing native guarded Page transaction counter: %v", err)
		}
		count, err := strconv.ParseUint(rows[0], 10, 64)
		if err != nil || count == 0 {
			t.Fatalf("crossing used no acknowledged guarded Page batches: %v, %v", count, err)
		}
		t.Logf("guarded V2 native crossing at revision %d, acknowledged guard batches %d", verifiedCrossingRevision, count)
		return
	}

	checkpoint := haCommand(original.Entity, "page-mover-scalar", "checkpoint", "materialized")
	requireAuthority(t, c.awaitCommand(c.east, checkpoint), original.Entity, "west", original.Epoch)
	readReceipts := func() []authority.InspectedReceipt {
		t.Helper()
		inspection, err := store.InspectOperations(ctx, original.Entity, []string{"schedule:" + timer.ID, "command:" + checkpoint.ID})
		if err != nil || len(inspection.Receipts) != 2 {
			t.Fatalf("capture two keyed operation receipts: %+v %v", inspection, err)
		}
		for _, receipt := range inspection.Receipts {
			if !receipt.Found || receipt.Outcome != authority.Applied || receipt.Owner != "west" || receipt.Epoch != original.Epoch {
				t.Fatalf("missing original immutable west command receipt: %+v", receipt)
			}
		}
		return inspection.Receipts
	}
	receipts := readReceipts()
	scalar := readBase(receipts[1].Revision)
	if scalar.Revision != receipts[1].Revision || scalar.Revision <= crossed.Revision ||
		scalar.Authority != original || scalar.State.Position.X < crossed.State.Position.X ||
		string(scalar.State.Components["checkpoint"].Data) != "materialized" {
		t.Fatalf("east-routed scalar command wrote stale base instead of materializing the live page: %+v", scalar)
	}
	moving := awaitEastPosition("west", scalar.State.Position.X, original.Epoch)
	awaitEastView(moving, "checkpoint", "materialized")

	// Kill the authority between Tick transactions while the effective
	// position is ahead of the physical base. No scalar stop can mask recovery.
	c.westProcess.stop()
	stopped, _ := resizePlacement(t, c, store, original.Entity)
	if stopped.Authority != original || stopped.State.Position.X < moving.State.Position.X ||
		readBase(stopped.Revision).Revision != scalar.Revision || stopped.Revision <= scalar.Revision {
		t.Fatalf("did not kill west with a durable overlay ahead of its base: %+v", stopped)
	}
	legacy := c.config
	legacy.StickyMotionPages = false
	legacy.StickyMotionMarkerDelta = false
	raw, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	legacyConfig := filepath.Join(c.work, "mesh-without-sticky-motion-pages.json")
	if err := os.WriteFile(legacyConfig, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Run("prior_storage_mode", func(t *testing.T) {
		requireWorkerRejectsMode(t, c, store, legacyConfig, c.world, "namespace placement write mode changed", stopped)
	})
	t.Run("prior_binary", func(t *testing.T) {
		binary := os.Getenv("DWE_TEST_PRE_MOTION_PAGES_WORLDD")
		if binary == "" {
			t.Skip("set DWE_TEST_PRE_MOTION_PAGES_WORLDD to a pre-motion-page worldd binary")
		}
		requireWorkerRejectsMode(t, c, store, legacyConfig, binary, "invalid stored topology", stopped)
	})

	stopped, _ = resizePlacement(t, c, store, original.Entity)
	var westOps string
	managementFlags := []string{"-management-listen", managementAddress, "-management-traces"}
	if markerDelta {
		address := authorityAddresses(t, 1)[0]
		westOps = "http://" + address
		managementFlags = append(managementFlags, "-ops-listen", address)
	}
	c.westProcess = c.startWorkerAtStore("west-compact-motion-reopened", "west", c.store, managementFlags...)
	awaitStickyResizeReady(t, c, c.west, http.StatusOK)
	recovered := awaitEastPosition("west", stopped.State.Position.X, original.Epoch+1)
	// The first startup job may recover and then move through the scalar
	// path. Locate its earlier recovery write by the durable incarnation
	// transition and compare the exact historical base, not its successor.
	oldRevision, newRevision := stopped.Revision, recovered.Revision
	for newRevision-oldRevision > 1 {
		at := oldRevision + (newRevision-oldRevision)/2
		if readBase(at).Authority.Incarnation == stopped.Authority.Incarnation {
			oldRevision = at
		} else {
			newRevision = at
		}
	}
	restartBase := readBase(newRevision)
	if recovered.Authority.Incarnation == original.Incarnation || recovered.Fencing == stopped.Fencing ||
		restartBase.Authority != recovered.Authority || restartBase.Fencing != recovered.Fencing ||
		restartBase.Revision != newRevision || recovered.Revision <= restartBase.Revision ||
		!reflect.DeepEqual(restartBase.State, stopped.State) || !reflect.DeepEqual(recovered.Timers, stopped.Timers) {
		t.Fatalf("restart did not materialize the last durable page before resuming Tick: last=%+v base=%+v current=%+v", stopped, restartBase, recovered)
	}
	awaitEastView(recovered, "checkpoint", "materialized")
	waitFor(t, ctx, "one native Worker recovery tied to the first durable reattachment", func(ctx context.Context) error {
		page, err := management.Events(ctx, v1.EventQuery{World: c.config.World, Space: c.config.Space,
			Worker: "west", Entity: original.Entity, Type: "worker.recovered"})
		if err != nil {
			return err
		}
		if len(page.Events) != 1 {
			return fmt.Errorf("expected exactly one Worker recovery, got %+v", page)
		}
		event := page.Events[0]
		payload, ok := event.Payload.(map[string]any)
		if !ok || event.EventOrigin != v1.NativeRuntimeEvent || event.SourceGeneration != recovered.Authority.Incarnation ||
			event.SourceID != "west" || event.CellID != "west" || event.Epoch != recovered.Authority.Epoch || event.TraceID == "" ||
			payload["reason"] != "first_entity_reattached" || payload["revision"] != strconv.FormatInt(restartBase.Revision, 10) ||
			payload["previousEpoch"] != strconv.FormatUint(uint64(stopped.Authority.Epoch), 10) {
			return fmt.Errorf("Worker recovery differs from first reattachment: %+v", event)
		}
		t.Logf("native Worker recovery confirmed at historical entity reattachment revision %d", restartBase.Revision)
		return nil
	})

	const deltaProofMetric = `dwe_world_work_tick_marker_delta_total{kind="proved_reads"}`
	var proofsBefore uint64
	if markerDelta {
		waitFor(t, ctx, "restarted west uses identified marker deltas", func(ctx context.Context) error {
			var err error
			proofsBefore, err = nativeMotionStat(ctx, c.client, westOps, deltaProofMetric)
			if err != nil || proofsBefore == 0 {
				return fmt.Errorf("no proved delta while source owns entity: proofs=%d err=%v", proofsBefore, err)
			}
			return nil
		})
	}
	request := mesh.AuthorityOffloadRequest{MigrationID: "compact-west-to-east", Entity: original.Entity,
		SourceEpoch: recovered.Authority.Epoch, TargetNode: "east", TargetCell: "east"}
	result := requireNativeOffload(t, c, c.east, request)
	status, err := store.InspectMigration(ctx, original.Entity, authority.OffloadMigrationID(request.MigrationID))
	if err != nil || result.Stage != mesh.OffloadCommitted || result.TargetEpoch != recovered.Authority.Epoch+1 ||
		status.Evidence != authority.MigrationEvidenceTerminal || status.Revision != result.Revision || status.Metadata == nil ||
		status.Metadata.Stage != authority.Committed || status.Metadata.Source.Node != "west" || status.Metadata.Target.Node != "east" {
		t.Fatalf("offload did not publish durable authority transfer: %+v %+v %v", result, status, err)
	}
	if markerDelta {
		markerKey := func(node foundation.NodeID) string {
			return prefix + "work/v1/" + base64.RawURLEncoding.EncodeToString([]byte(node)) + fmt.Sprintf("/%x", uint64(original.Entity))
		}
		_, previousSource := historicalMotionPageKey(t, c, ctx, markerKey(recovered.Authority.Node), status.Revision-1)
		_, stagedSource := historicalMotionPageKey(t, c, ctx, markerKey(recovered.Authority.Node), status.Revision)
		_, currentTarget := historicalMotionPageKey(t, c, ctx, markerKey(request.TargetNode), status.Revision)
		if !previousSource || stagedSource || !currentTarget {
			t.Fatalf("offload did not retire the exact source marker at its commit: prior=%t source=%t target=%t", previousSource, stagedSource, currentTarget)
		}
		waitFor(t, ctx, "west still proves marker scope after the offload departure", func(ctx context.Context) error {
			proofs, err := nativeMotionStat(ctx, c.client, westOps, deltaProofMetric)
			if err != nil || proofs <= proofsBefore {
				return fmt.Errorf("source did not resume delta proofs: before=%d current=%d err=%v", proofsBefore, proofs, err)
			}
			t.Logf("restarted West marker delta proofs before and after offload: %d -> %d", proofsBefore, proofs)
			return nil
		})
	}

	// A historical read at the immutable Commit receipt removes the race
	// between Forwarding and the east Tick's first page update.
	committedBase := readBase(status.Revision)
	_, earlyPage := historicalMotionPageKey(t, c, ctx, pageKey("east"), status.Revision)
	requireAuthority(t, committedBase.Authority, original.Entity, "east", result.TargetEpoch)
	if earlyPage || committedBase.Revision != status.Revision || committedBase.Fencing == recovered.Fencing ||
		committedBase.Migration == nil || committedBase.Migration.Stage != authority.Committed ||
		!reflect.DeepEqual(committedBase.State, committedBase.Migration.Destination) ||
		!reflect.DeepEqual(committedBase.Timers, stopped.Timers) ||
		committedBase.State.Position.X < recovered.State.Position.X || committedBase.State.Velocity.X != 1 ||
		string(committedBase.State.Components["private"].Data) != "stored-only" {
		t.Fatalf("offload did not materialize exact state before an east page existed: %+v", committedBase)
	}

	eastMotion := awaitEastPosition("east", committedBase.State.Position.X, result.TargetEpoch)
	eastPage, found := historicalMotionPageKey(t, c, ctx, pageKey("east"), eastMotion.Revision)
	if !found || eastPage.Revision != eastMotion.Revision || eastPage.Revision <= committedBase.Revision ||
		eastMotion.Fencing != committedBase.Fencing || eastMotion.State.Version <= committedBase.State.Version {
		t.Fatalf("east did not advance from the committed full record: %+v page revision=%d", eastMotion, eastPage.Revision)
	}
	old := mesh.RoutedCommandV2{Authority: recovered.Authority, Fencing: recovered.Fencing,
		Request: haCommand(original.Entity, "page-mover-old-writer", "forbidden", "stale")}
	if err := mesh.Call(ctx, c.client, c.west, "/internal/v2/command", c.config.Secret, old, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("former West authority remained writable: %v", err)
	}
	assertRejection := func(command mesh.RoutedCommandV2, reason string) {
		t.Helper()
		query := v1.EventQuery{World: c.config.World, Space: c.config.Space, Worker: "west",
			Entity: original.Entity, CommandID: command.Request.ID, Type: "authority.rejected"}
		waitFor(t, ctx, "one native authority rejection for "+command.Request.ID, func(ctx context.Context) error {
			page, err := management.Events(ctx, query)
			if err != nil {
				return err
			}
			if len(page.Events) != 1 {
				return fmt.Errorf("expected one native authority rejection, got %+v", page)
			}
			event := page.Events[0]
			payload, ok := event.Payload.(map[string]any)
			if !ok || event.EventOrigin != v1.NativeRuntimeEvent || event.SourceID != "west" || event.WorkerID != "west" ||
				event.EntityID != original.Entity || event.CommandID != command.Request.ID || event.TraceID == "" || event.SpanID == "" ||
				event.CellID != "" || event.Epoch != 0 || payload["previousEpoch"] != strconv.FormatUint(uint64(command.Authority.Epoch), 10) ||
				payload["previousCell"] != string(command.Authority.Cell) || payload["reason"] != reason {
				return fmt.Errorf("authority rejection has incorrect scope, routing claim or outcome: %+v", event)
			}
			t.Logf("native rejection %s for %s traced at %s", reason, event.CommandID, event.TraceID)
			return nil
		})
	}
	assertRejection(old, "authority_fenced")
	previousGeneration := mesh.RoutedCommandV2{Authority: seed.Authority, Fencing: seed.Fencing,
		Request: haCommand(original.Entity, "page-mover-old-incarnation", "forbidden", "stale")}
	if err := mesh.Call(ctx, c.client, c.west, "/internal/v2/command", c.config.Secret, previousGeneration, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("prior West incarnation remained writable: %v", err)
	}
	assertRejection(previousGeneration, "route_fence_mismatch")
	rejectedTimers := []string{"page-mover-old-writer-timer", "page-mover-old-incarnation-timer"}
	for index, test := range []struct {
		claimed authority.Record
		reason  string
	}{
		{recovered, "authority_fenced"},
		{seed, "route_fence_mismatch"},
	} {
		timerID := rejectedTimers[index]
		request := mesh.RoutedTimer{Authority: test.claimed.Authority, Fencing: test.claimed.Fencing,
			Request: mesh.TimerRequest{ID: timerID, At: time.Now().UTC().Add(time.Hour),
				Command: entity.Command{Target: original.Entity, Kind: entity.SetComponent, Key: "stale-timer",
					Component: entity.Component{Public: true, Data: []byte("forbidden")}}}}
		if err := mesh.Call(ctx, c.client, c.west, "/internal/v2/timer", c.config.Secret, request, nil); !httpStatus(err, http.StatusConflict) {
			t.Fatalf("former authority accepted timer %s: %v", timerID, err)
		}
		query := v1.EventQuery{World: c.config.World, Space: c.config.Space, Worker: "west",
			Entity: original.Entity, Type: "authority.rejected"}
		waitFor(t, ctx, "native authority rejection for timer "+timerID, func(ctx context.Context) error {
			page, err := management.Events(ctx, query)
			if err != nil {
				return err
			}
			var matching []v1.Event
			for _, event := range page.Events {
				if payload, ok := event.Payload.(map[string]any); ok && payload["timerId"] == timerID {
					if payload["reason"] != test.reason ||
						payload["previousEpoch"] != strconv.FormatUint(uint64(test.claimed.Authority.Epoch), 10) ||
						payload["previousCell"] != string(test.claimed.Authority.Cell) {
						return fmt.Errorf("timer rejection had incorrect routed authority: %+v", event)
					}
					matching = append(matching, event)
				}
			}
			if len(matching) != 1 {
				return fmt.Errorf("expected one timer rejection, found %d", len(matching))
			}
			event := matching[0]
			if event.EventOrigin != v1.NativeRuntimeEvent || event.EntityID != original.Entity ||
				event.WorkerID != "west" || event.CommandID != "" || event.TraceID == "" || event.SpanID == "" ||
				event.Epoch != 0 || event.CellID != "" {
				return fmt.Errorf("timer rejection had incorrect native identity: %+v", event)
			}
			trace, err := management.Trace(ctx, v1.TraceQuery{World: query.World, Space: query.Space, Worker: "west", TraceID: event.TraceID})
			if err != nil {
				return err
			}
			for _, span := range trace.Spans {
				if span.ID == event.SpanID && span.EntityID == original.Entity && span.HTTPStatus == http.StatusConflict {
					t.Logf("native %s for timer %s correlated actual HTTP 409 Span %s", test.reason, timerID, span.ID)
					return nil
				}
			}
			return fmt.Errorf("rejected timer has no sourced HTTP 409 span: %+v", trace)
		})
	}
	evidence, err := store.InspectOperations(ctx, original.Entity, []string{"schedule:" + rejectedTimers[0], "schedule:" + rejectedTimers[1]})
	if err != nil || len(evidence.Receipts) != 2 || evidence.Receipts[0].Found || evidence.Receipts[1].Found {
		t.Fatalf("rejected timers have unexpected receipts: %+v %v", evidence, err)
	}
	active, err := store.Get(ctx, original.Entity)
	if err != nil || !reflect.DeepEqual(active.Timers, committedBase.Timers) {
		t.Fatalf("rejected timers changed the authoritative timer list: %+v %v", active.Timers, err)
	}
	if markerDelta && os.Getenv("WF_STUDIO_HANDOFF_BROWSER") == "1" {
		runStudioMotionBrowser(c, []string{managementAddress}, "opens the Trace for a fenced",
			"WF_STUDIO_FENCED_COMMAND="+old.Request.ID, "WF_STUDIO_FENCED_TIMER="+rejectedTimers[0], "WF_STUDIO_FENCED_EPOCH="+strconv.FormatUint(uint64(old.Authority.Epoch), 10))
	}
	if replay := requireNativeOffload(t, c, c.west, request); replay != result {
		t.Fatalf("offload replay returned a different receipt: %+v", replay)
	}
	requireAuthority(t, c.awaitCommand(c.west, checkpoint), original.Entity, "east", result.TargetEpoch)
	if after := readReceipts(); !reflect.DeepEqual(after, receipts) {
		t.Fatalf("restart, offload or command replay rewrote immutable receipts: %+v", after)
	}
	awaitEastView(eastMotion, "checkpoint", "materialized")
	if final := c.topology(c.east); !reflect.DeepEqual(final, topology) {
		t.Fatalf("movement, restart or offload changed fixed topology: %+v", final)
	}
	t.Logf("native compact motion revisions west page %d, scalar %d, exact restart base %d, East Commit %d, East page %d; Epoch %d -> %d -> %d",
		firstPage.Revision, scalar.Revision, restartBase.Revision, status.Revision, eastPage.Revision,
		original.Epoch, recovered.Authority.Epoch, eastMotion.Authority.Epoch)
}

// The test uses real etcd's pinned range to inspect one physical key at the
// exact migration Commit; logical Get hides physical representation changes.
func historicalMotionPageKey(t *testing.T, c *authorityCluster, ctx context.Context, key string, revision int64) (authoritykv.Value, bool) {
	t.Helper()
	var body json.RawMessage
	if err := mesh.Call(ctx, c.client, c.store, "/v3/kv/range", "", map[string]string{
		"key": base64.StdEncoding.EncodeToString([]byte(key)), "revision": strconv.FormatInt(revision, 10),
	}, &body); err != nil {
		t.Fatalf("native key read at revision %d: %v", revision, err)
	}
	var rangeReply struct {
		More bool
		KVs  []struct {
			Key      []byte
			Value    []byte
			Revision int64 `json:"mod_revision,string"`
		} `json:"kvs"`
	}
	if err := json.Unmarshal(body, &rangeReply); err != nil || rangeReply.More || len(rangeReply.KVs) > 1 {
		t.Fatalf("invalid exact etcd response for revision %d: %v", revision, err)
	}
	if len(rangeReply.KVs) == 0 {
		return authoritykv.Value{}, false
	}
	row := rangeReply.KVs[0]
	if string(row.Key) != key || row.Revision <= 0 || row.Revision > revision {
		t.Fatalf("native response does not prove the requested key at revision %d: %q revision=%d", revision, row.Key, row.Revision)
	}
	return authoritykv.Value{Key: key, Revision: row.Revision, Data: row.Value}, true
}
