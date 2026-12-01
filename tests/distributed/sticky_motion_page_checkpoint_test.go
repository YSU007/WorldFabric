package distributed_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeCompactMotionCheckpointRestore(t *testing.T) {
	if testing.Short() {
		t.Skip("requires native three-member etcd clusters and snapshot tools")
	}
	etcdutl, err := exec.LookPath("etcdutl")
	if err != nil {
		t.Skip("etcdutl is required to restore a real etcd snapshot")
	}
	t.Run("wire-v1", func(t *testing.T) { testNativeCompactMotionCheckpointRestore(t, etcdutl, 1) })
	t.Run("guarded-wire-v2", func(t *testing.T) { testNativeCompactMotionCheckpointRestore(t, etcdutl, 2) })
	t.Run("guarded-wire-v3-lossless", func(t *testing.T) { testNativeCompactMotionCheckpointRestore(t, etcdutl, 3) })
	t.Run("guarded-wire-v5-relative", func(t *testing.T) { testNativeCompactMotionCheckpointRestore(t, etcdutl, 5) })
}

func testNativeCompactMotionCheckpointRestore(t *testing.T, etcdutl string, wireVersion uint32) {
	t.Helper()
	guarded := wireVersion >= 2
	relative := wireVersion == 5
	lossless := wireVersion == 3 || relative
	h := startHACluster(t, func(config *mesh.Config) {
		config.DurableStickyOwnership = true
		config.StickyMotionPages = true
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		config.StickyMotionMarkerDelta = true
		setGuardedMotionPageV2(config, guarded)
		if lossless {
			config.StickyMotionLargePageGuardBatch = true
			config.StickyMotionWidePages = true
			config.StickyMotionRosterStamp = true
			config.StickyMotionCompactVelocityReceipts = true
			config.StickyMotionLosslessPages = true
			config.StickyMotionRelativePages = relative
			if relative {
				config.TickInterval = mesh.RelativeMotionPageStep
			}
		}
	})
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	worldctl := filepath.Join(h.work, "worldctl")
	build := exec.CommandContext(h.ctx, "go", "build", "-o", worldctl, "./cmd/worldctl")
	build.Dir = root
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build worldctl: %v\n%s", err, out)
	}
	checkpoint := func(args ...string) {
		t.Helper()
		cmd := exec.CommandContext(h.ctx, filepath.Join(root, "tools", "checkpoint.sh"), args...)
		cmd.Env = append(os.Environ(), "ETCDCTL="+h.etcdctl, "ETCDUTL="+etcdutl)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("checkpoint %s: %v\n%s", args[0], err, out)
		}
	}
	control := func(subcommand string, result any, args ...string) {
		t.Helper()
		flags := []string{subcommand, "-world", string(h.config.World), "-space", string(h.config.Space),
			"-store", h.endpoints(), "-sticky-motion-pages"}
		out, err := exec.CommandContext(h.ctx, worldctl, append(flags, args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("worldctl %s: %v\n%s", subcommand, err, out)
		}
		if err := json.Unmarshal(out, result); err != nil {
			t.Fatalf("decode worldctl %s: %v\n%s", subcommand, err, out)
		}
	}
	namespace := authority.Namespace(h.config.World, h.config.Space)
	open := func() (*authoritykv.Etcd, *authority.Store) {
		t.Helper()
		raw, err := authoritykv.NewEtcd(strings.Split(h.endpoints(), ","), h.client)
		if err != nil {
			t.Fatal(err)
		}
		store, err := authority.OpenExistingMotionPageTopology(h.ctx, raw, namespace)
		if err != nil {
			t.Fatal(err)
		}
		return raw, store
	}
	readRow := func(raw *authoritykv.Etcd, key string) authoritykv.Value {
		t.Helper()
		value, found, err := raw.Get(h.ctx, key)
		if err != nil || !found {
			t.Fatalf("physical checkpoint key %s: found=%t err=%v", key, found, err)
		}
		return value
	}
	requirePageWire := func(page authoritykv.Value) {
		t.Helper()
		if len(page.Data) < 4 || binary.BigEndian.Uint32(page.Data) != wireVersion {
			t.Fatalf("physical page %q at revision %d did not use wire v%d", page.Key, page.Revision, wireVersion)
		}
	}
	requireGuard := func(guard authoritykv.Value, revision int64) {
		t.Helper()
		if guard.Revision != revision || !bytes.Equal(guard.Data, []byte{1}) {
			t.Fatalf("incorrect cohort guard for base revision %d: %+v", revision, guard)
		}
	}

	sourceCluster := h.snapshotClusterID()
	raw, store := open()
	var peerMover mesh.Authority
	if lossless {
		// A second row is outside the east observation region. V3 uses its
		// shared bits. V5 can replay it while the timed mover stays absolute.
		spec := entity.Spec{Kind: "checkpoint-cohort-peer", Position: foundation.Vec2{X: -8}, Velocity: foundation.Vec2{X: -0.125}}
		if err := h.call(h.ctx, h.west, "/v1/spawn", spec, &peerMover); err != nil {
			t.Fatal(err)
		}
		requireAuthority(t, peerMover, peerMover.Entity, "west", 1)
	}
	mover := h.spawn(h.west, "compact-checkpoint-mover", -0.04)
	requireAuthority(t, mover, mover.Entity, "west", 1)
	private := haCommand(mover.Entity, "compact-checkpoint-private", "private", "stored-only")
	private.Command.Component.Public = false
	requireAuthority(t, h.awaitCommand(h.east, private), mover.Entity, "west", mover.Epoch)
	due := time.Now().UTC().Add(5 * time.Second)
	timer := mesh.TimerRequest{ID: "compact-checkpoint-pending", At: due,
		Command: haCommand(mover.Entity, "unused", "arrival", "settled").Command}
	if err := h.call(h.ctx, h.east, "/v2/timer", timer, nil); err != nil {
		t.Fatal(err)
	}
	velocity := mesh.CommandRequest{ID: "compact-checkpoint-velocity", Command: entity.Command{
		Target: mover.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 1},
	}}
	requireAuthority(t, h.awaitCommand(h.east, velocity), mover.Entity, "west", mover.Epoch)
	waitFor(t, h.ctx, "west-owned motion crosses into east", func(ctx context.Context) error {
		row, placement, err := store.GetActivePlacement(ctx, mover.Entity)
		if err == nil && (placement.Cell != "east" || row.Authority != mover || row.State.Position.X <= 0.05) {
			err = fmt.Errorf("motion has not reached east with west authority: %+v at %+v", row, placement)
		}
		return err
	})

	// Quiesce the only writer without a scalar stop, which would materialize
	// the position and no longer exercise recovery from the compact page alone.
	h.westProcess.stop()
	held := failoverRecord(t, h.ctx, store, mover.Entity)
	prefix := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(namespace)) + "/"
	baseKey := prefix + fmt.Sprintf("motion-records/v1/%x", mover.Entity)
	width, family := uint64(128), "v1/"
	if lossless {
		width, family = authority.WideMotionPageWidth, "v3-512/"
		if relative {
			family = "v5-512/"
		}
		if (uint64(peerMover.Entity)-1)/width != (uint64(mover.Entity)-1)/width {
			t.Fatal("the lossless companion must occupy the same physical page")
		}
	}
	cohort := base64.RawURLEncoding.EncodeToString([]byte(mover.Node)) + fmt.Sprintf("/%x", (uint64(mover.Entity)-1)/width)
	pageKey, guardKey := prefix+"motion-pages/"+family+cohort, prefix+"motion-base-guards/"+family+cohort
	base, page := readRow(raw, baseKey), readRow(raw, pageKey)
	requirePageWire(page)
	snapshotRows := []authoritykv.Value{base, page}
	var heldPeer authority.Record
	if relative {
		heldPeer = failoverRecord(t, h.ctx, store, peerMover.Entity)
		peerBase := readRow(raw, prefix+fmt.Sprintf("motion-records/v1/%x", peerMover.Entity))
		snapshotRows = append(snapshotRows, peerBase)
		var physical authority.Record
		if err := json.Unmarshal(peerBase.Data, &physical); err != nil {
			t.Fatal(err)
		}
		steps := heldPeer.State.Version - physical.State.Version
		if heldPeer.Authority != peerMover || heldPeer.Fencing != physical.Fencing || heldPeer.Revision != page.Revision ||
			peerBase.Revision >= page.Revision || steps == 0 || steps > 128 || len(heldPeer.Timers) != 0 {
			t.Fatalf("V5 peer did not have a live relative overlay: logical=%+v base=%+v", heldPeer, physical)
		}
		x := physical.State.Position.X
		for range steps {
			x = math.FMA(physical.State.Velocity.X, mesh.RelativeMotionPageStep.Seconds(), x)
		}
		if math.Float64bits(x) != math.Float64bits(heldPeer.State.Position.X) {
			t.Fatalf("V5 peer position bits differ from repeated steps: %g vs %g", heldPeer.State.Position.X, x)
		}
	}
	if guarded {
		guard := readRow(raw, guardKey)
		requireGuard(guard, base.Revision)
		if guard.LeaseID != 0 {
			t.Fatalf("durable cohort guard unexpectedly uses lease %d", guard.LeaseID)
		}
		snapshotRows = append(snapshotRows, guard)
	}
	var physical authority.Record
	if err := json.Unmarshal(base.Data, &physical); err != nil {
		t.Fatal(err)
	}
	if base.Revision >= page.Revision || held.Revision != page.Revision || held.Authority != mover ||
		held.Fencing != physical.Fencing || held.State.Position.X <= 0.05 || physical.State.Position.X != -0.04 ||
		held.State.Version <= physical.State.Version || held.State.ViewVersion <= physical.State.ViewVersion ||
		held.State.Velocity != velocity.Command.Vector || !reflect.DeepEqual(held.Timers, physical.Timers) ||
		len(held.Timers) != 1 || held.Timers[0].ID != timer.ID || !held.Timers[0].At.Equal(due) ||
		string(physical.State.Components["private"].Data) != "stored-only" || physical.State.Components["private"].Public {
		t.Fatalf("source cut lacks an unmaterialized page position and base timer/private state: logical=%+v base=%+v base_rev=%d page_rev=%d",
			held, physical, base.Revision, page.Revision)
	}
	inspectMover := func() authority.OperationInspection {
		t.Helper()
		var result authority.OperationInspection
		control("inspect-operations", &result, "-entity", fmt.Sprint(mover.Entity),
			"-operation", "command:"+private.ID, "-operation", "schedule:"+timer.ID,
			"-operation", "command:"+velocity.ID, "-operation", "fire:"+timer.ID)
		return result
	}
	prior := inspectMover()
	if prior.Position != held.State.Position || prior.RecordRevision != held.Revision || prior.Version != held.State.Version ||
		prior.ViewVersion != held.State.ViewVersion || prior.Velocity != velocity.Command.Vector || len(prior.Receipts) != 4 {
		t.Fatalf("source operation inspection missed the page or exact receipts: %+v", prior)
	}
	for _, receipt := range prior.Receipts[:3] {
		if !receipt.Found || receipt.Outcome != authority.Applied || receipt.Owner != mover.Node ||
			receipt.Epoch != mover.Epoch || receipt.Revision > base.Revision {
			t.Fatalf("invalid pre-cut receipt: %+v", receipt)
		}
	}
	if prior.Receipts[3].Found {
		t.Fatalf("timer fired before the checkpoint: %+v", prior.Receipts[3])
	}
	backup := filepath.Join(h.work, "compact-checkpoint")
	status := filepath.Join(backup, "status.json")
	checkpoint("save", h.members[h.leader()].clientURL, backup)

	lost := h.spawn(h.east, "compact-allocated-after-cut", 8)
	lostEffect := haCommand(lost.Entity, "compact-checkpoint-post-cut", "allocation", "post-cut")
	requireAuthority(t, h.awaitCommand(h.east, lostEffect), lost.Entity, "east", lost.Epoch)
	if lost.Entity <= mover.Entity {
		t.Fatalf("post-cut allocation did not advance past %d: %+v", mover.Entity, lost)
	}
	choices := []mesh.CommandRequest{private, velocity, lostEffect}
	sourceReceipts := h.readCheckpointReceipts(worldctl, "compact-source-receipts.json", choices)
	replacement := h.reserveMembers("compact-restore")
	h.eastProcess.stop()
	for _, member := range h.members {
		member.process.stop()
	}

	h.members = replacement
	for _, member := range h.members {
		checkpoint("restore", filepath.Join(backup, "snapshot.db"), member.dataDir, member.name,
			member.peerURL, h.bootstrap(), h.clusterToken(), "--bump-revision", "1000000")
	}
	for i := range h.members {
		h.startMember(i, "compact-restored")
	}
	h.awaitQuorum()
	targetCluster := h.snapshotClusterID()
	if targetCluster == sourceCluster {
		t.Fatal("compact restore reused the source etcd cluster")
	}
	targetReceipts := h.readCheckpointReceipts(worldctl, "compact-restored-receipts.json", choices)
	h.checkCheckpointReceipts(root, status, sourceReceipts, targetReceipts, 2, 1, true)
	raw, store = open()
	for _, original := range snapshotRows {
		restored := readRow(raw, original.Key)
		if restored.Revision != original.Revision || restored.LeaseID != original.LeaseID || !bytes.Equal(restored.Data, original.Data) {
			t.Fatalf("restored physical key %s changed at revision %d: restored=%d", original.Key, original.Revision, restored.Revision)
		}
		if restored.Key == pageKey {
			requirePageWire(restored)
		}
	}
	restored := failoverRecord(t, h.ctx, store, mover.Entity)
	if relative {
		restoredPeer := failoverRecord(t, h.ctx, store, peerMover.Entity)
		if !reflect.DeepEqual(restoredPeer, heldPeer) ||
			math.Float64bits(restoredPeer.State.Position.X) != math.Float64bits(heldPeer.State.Position.X) {
			t.Fatalf("snapshot restore changed relative state or fence: before=%+v after=%+v", heldPeer, restoredPeer)
		}
	}
	if restored.Authority != held.Authority || restored.Fencing != held.Fencing || restored.Revision != held.Revision ||
		!reflect.DeepEqual(restored.State, held.State) || !reflect.DeepEqual(restored.Timers, held.Timers) ||
		!reflect.DeepEqual(inspectMover(), prior) {
		t.Fatalf("restored logical page/timer/receipts differ before any Worker: before=%+v after=%+v", held, restored)
	}
	if _, err := store.Get(h.ctx, lost.Entity); !errors.Is(err, authority.ErrNotFound) {
		t.Fatalf("post-cut entity is visible after restore: %v", err)
	}
	var floor struct {
		EntityID foundation.EntityID `json:"entity_id_floor"`
	}
	control("reserve-entity-ids", &floor, "-floor", fmt.Sprint(lost.Entity))
	allocator := readRow(raw, prefix+"next-id")
	if floor.EntityID != lost.Entity || string(allocator.Data) != fmt.Sprint(lost.Entity) {
		t.Fatalf("compact allocator floor=%d, persisted=%q issued after cut=%d", floor.EntityID, allocator.Data, lost.Entity)
	}
	floor.EntityID = 0
	control("reserve-entity-ids", &floor, "-floor", fmt.Sprint(lost.Entity))
	afterReplay := readRow(raw, allocator.Key)
	if floor.EntityID != lost.Entity || afterReplay.Revision != allocator.Revision || !bytes.Equal(afterReplay.Data, allocator.Data) {
		t.Fatalf("compact allocator floor retry was not a no-op: floor=%d first=%+v second=%+v", floor.EntityID, allocator, afterReplay)
	}

	waitForTime(t, h.ctx, due)
	h.westProcess = h.startWorld("west-compact-restored", "west")
	h.eastProcess = h.startWorld("east-compact-restored", "east")
	h.awaitStatus(h.west, "/readyz", http.StatusOK)
	h.awaitStatus(h.east, "/readyz", http.StatusOK)
	var resumed authority.Record
	waitFor(t, h.ctx, "new west incarnation settles the timer and resumes page motion", func(ctx context.Context) error {
		state, placement, err := store.GetActivePlacement(ctx, mover.Entity)
		if err != nil {
			return err
		}
		if string(state.State.Components["arrival"].Data) != "settled" || len(state.Timers) != 0 ||
			state.State.Position.X <= restored.State.Position.X || state.State.Version <= restored.State.Version ||
			state.State.ViewVersion <= restored.State.ViewVersion || placement.Cell != "east" ||
			state.Authority.Node != mover.Node || state.Authority.Cell != mover.Cell || state.Authority.Epoch != mover.Epoch+1 ||
			state.Authority.Incarnation == mover.Incarnation || state.Fencing == restored.Fencing ||
			state.State.Velocity != velocity.Command.Vector || string(state.State.Components["private"].Data) != "stored-only" {
			return fmt.Errorf("waiting for restored timer, motion and fresh fence: %+v", state)
		}
		currentPage := readRow(raw, pageKey)
		currentBase := readRow(raw, baseKey)
		if state.Revision <= currentBase.Revision || state.Revision > currentPage.Revision || currentBase.Revision <= base.Revision {
			return fmt.Errorf("timer settled but no newer page movement followed: row=%d base=%d page=%d",
				state.Revision, currentBase.Revision, currentPage.Revision)
		}
		requirePageWire(currentPage)
		resumed = state
		return nil
	})
	// Supply the live record revision while claiming the retired incarnation:
	// the transaction must reject its authority, not just an obsolete revision.
	stale := resumed.State
	destination := stale.Position
	destination.X++
	if err := stale.ApplyKinematics(entity.Command{Target: mover.Entity, Kind: entity.Move, Vector: destination}); err != nil {
		t.Fatal(err)
	}
	oldActor := mesh.Identity{Node: mover.Node, Incarnation: mover.Incarnation}
	if _, err := store.Commit(h.ctx, oldActor, resumed, authority.Update{State: stale}); !errors.Is(err, authority.ErrFenced) || errors.Is(err, authority.ErrPlacementMode) {
		t.Fatalf("restored cluster did not fence the source incarnation: %v", err)
	}
	h.checkReceipt(private)
	requireAuthority(t, h.awaitCommand(h.east, velocity), mover.Entity, resumed.Authority.Node, resumed.Authority.Epoch)
	next := h.spawn(h.west, "compact-allocated-after-restore", -8)
	if next.Entity <= lost.Entity {
		t.Fatalf("restored allocator reused an ID: old=%d next=%d", lost.Entity, next.Entity)
	}
	region := foundation.Bounds{Min: foundation.Vec2{X: 0, Y: -1}, Max: foundation.Vec2{X: 32, Y: 1}}
	waitFor(t, h.ctx, "east AOI publishes the resumed public view with no private state", func(ctx context.Context) error {
		var views []entity.View
		if err := h.call(ctx, h.east, "/v1/query", region, &views); err != nil {
			return err
		}
		if len(views) != 1 || views[0].ID != mover.Entity || views[0].Position.X < resumed.State.Position.X ||
			string(views[0].Components["arrival"]) != "settled" || views[0].Components["private"] != nil {
			return fmt.Errorf("stale, duplicated or unauthorized compact checkpoint view: %+v", views)
		}
		return nil
	})
	final := inspectMover()
	if len(final.Receipts) != 4 || !reflect.DeepEqual(final.Receipts[:3], prior.Receipts[:3]) {
		t.Fatalf("pre-cut receipts changed after replay and recovery: %+v", final.Receipts)
	}
	fire := final.Receipts[3]
	if !fire.Found || fire.Outcome != authority.Applied || fire.Owner != mover.Node ||
		fire.Epoch != mover.Epoch+1 || fire.Revision <= restored.Revision {
		t.Fatalf("timer has no exact post-recovery settlement receipt: %+v", fire)
	}
	if guarded {
		// Check the revision where the timer settled. The later spawn may
		// have advanced this same physical cohort's guard.
		probe := *h.authorityCluster
		probe.store = h.members[0].clientURL
		firedBase, found := historicalMotionPageKey(t, &probe, h.ctx, baseKey, fire.Revision)
		var settled authority.Record
		if !found || firedBase.Revision != fire.Revision || json.Unmarshal(firedBase.Data, &settled) != nil ||
			settled.Authority != resumed.Authority || settled.Fencing != resumed.Fencing || len(settled.Timers) != 0 ||
			settled.State.Version != fire.Version || settled.State.ViewVersion != fire.ViewVersion ||
			string(settled.State.Components["arrival"].Data) != "settled" {
			t.Fatalf("timer receipt did not share its restored authority base write: receipt=%+v base=%+v", fire, settled)
		}
		firedGuard, found := historicalMotionPageKey(t, &probe, h.ctx, guardKey, fire.Revision)
		if !found {
			t.Fatalf("timer settlement at revision %d has no cohort guard", fire.Revision)
		}
		requireGuard(firedGuard, fire.Revision)
		t.Logf("wire v%d restored cohort guard=%d timer settlement cohort guard=%d", wireVersion, base.Revision, firedGuard.Revision)
	}
	settlements := 0
	_, err = store.ReplayJournal(h.ctx, 0, func(entry authority.JournalEntry) error {
		if entry.Entity == mover.Entity && entry.ID == "fire:"+timer.ID && entry.Outcome == authority.Applied {
			settlements++
		}
		return nil
	})
	if err != nil || settlements != 1 {
		t.Fatalf("expected one applied timer settlement in the restored journal: %d, %v", settlements, err)
	}
	t.Logf("compact checkpoint clusters=%d/%d source_base_revision=%d source_page_revision=%d held_x=%g resumed_x=%g "+
		"resumed_revision=%d fire_revision=%d epoch=%d/%d allocated_before_cut=%d allocated_after_cut=%d allocated_after_recovery=%d",
		sourceCluster, targetCluster, base.Revision, page.Revision, held.State.Position.X, resumed.State.Position.X,
		resumed.Revision, fire.Revision, mover.Epoch, resumed.Authority.Epoch, mover.Entity, lost.Entity, next.Entity)
}
