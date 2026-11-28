package distributed_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeStickyMotionPagesCrossRecoverAndOffload(t *testing.T) {
	testNativeStickyMotionPagesCrossRecoverAndOffload(t, false)
}

func TestNativeStickyMotionPagesMarkerDeltaCrossRecoverAndOffload(t *testing.T) {
	testNativeStickyMotionPagesCrossRecoverAndOffload(t, true)
}

func testNativeStickyMotionPagesCrossRecoverAndOffload(t *testing.T, markerDelta bool) {
	t.Helper()
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.DurableStickyOwnership, config.ScopedWorkIndex, config.StickyMotionPages = true, true, true
		config.RevisionedWorkIndex, config.StickyMotionMarkerDelta = markerDelta, markerDelta
		config.CacheMaxAge = 35 * time.Millisecond
		config.AdminToken = "sticky-motion-pages-native-admin"
	})
	ctx, cancel := context.WithTimeout(c.ctx, 45*time.Second)
	defer cancel()
	kv, _ := failoverStore(t, c.config, []string{c.store})
	topology := c.topology(c.west)
	namespace := authority.Namespace(c.config.World, c.config.Space)
	store, err := authority.OpenStickyMotionPageTopology(ctx, kv, namespace, topology)
	if err != nil {
		t.Fatal(err)
	}
	prefix := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(namespace)) + "/"
	spec := entity.Spec{Kind: "native-motion-page", Position: foundation.Vec2{X: -0.04},
		Components: map[string]entity.Component{
			"public":  {Public: true, Data: []byte("mesh-public")},
			"private": {Data: []byte("stored-only")},
		}}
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
	awaitEastView(crossed, "public", "mesh-public")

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
	if markerDelta {
		address := authorityAddresses(t, 1)[0]
		westOps = "http://" + address
		c.westProcess = c.startWorkerAtStore("west-compact-motion-reopened", "west", c.store, "-ops-listen", address)
	} else {
		c.westProcess = c.startWorker("west-compact-motion-reopened", "west")
	}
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
