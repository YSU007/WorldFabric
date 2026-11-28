package distributed_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"distributed_world_engine/engine/balance"
	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeStickyBalanceResumesOccupiedDrainAfterCoordinatorKill(t *testing.T) {
	const preferred foundation.NodeID = "scheduler-preferred"
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.DurableStickyOwnership, config.DurableStickyGeometry, config.DurableStickyResize = true, true, true
		config.DurableStickyBalance = true
		config.ScopedWorkIndex, config.RevisionedWorkIndex = true, true
		config.AdminToken = "sticky-balance-failover-admin"
		config.MemberLeaseTTL = 3 * time.Second
		config.Standby = []mesh.Standby{{Node: preferred, Cell: "east"}}
	})
	ctx, cancel := context.WithTimeout(c.ctx, 45*time.Second)
	defer cancel()
	kv, _ := failoverStore(t, c.config, []string{c.store})
	part := func(value string) string { return base64.RawURLEncoding.EncodeToString([]byte(value)) }
	prefix := "authority/" + part(authority.Namespace(c.config.World, c.config.Space)) + "/"
	roleKey := prefix + "balance-role"
	slotKey := prefix + "sticky-geometry-offload"
	initial := c.topology(c.west)
	store, err := authority.OpenStickyBalanceTopology(ctx, kv, authority.Namespace(c.config.World, c.config.Space), initial, c.config.Standby)
	if err != nil {
		t.Fatalf("open the same sticky writer mode as the native Workers: %v", err)
	}
	const leftX, childX, eastX = -24., -4., 12.
	anchor := c.spawn(c.west, "sticky-failover-original-west", leftX)
	east := c.spawn(c.east, "sticky-failover-east-guard", eastX)

	admission := mesh.NodeAddRequest{Node: "zz-child", Cell: "zz-child"}
	var added mesh.NodeAdmission
	if err := c.adminCall(ctx, c.west, mesh.NodeAddPath, admission, &added); err != nil ||
		added.NodeAddRequest != admission || added.Retired {
		t.Fatalf("admit drain source: %+v %v", added, err)
	}
	var watched atomic.Uint64
	gate := startMatchingEtcdPutGate(t, c.store, func(key string) bool {
		id := watched.Load()
		return id != 0 && strings.HasPrefix(key, prefix+"migrations/"+strconv.FormatUint(id, 16)+"/")
	}, 1, false) // Pass the Begin stamp, then hold the terminal stamp write.
	childURL := "http://" + authorityAddresses(t, 1)[0]
	startGeometryWorker(c, "sticky-drain-source", string(admission.Node), childURL, gate.endpoint)
	awaitStickyResizeReady(t, c, childURL, http.StatusServiceUnavailable)
	prepare := geometrySplitPlan(initial, "sticky-failover-setup", -8)
	for i := range prepare.Assignments {
		if prepare.Assignments[i].Cell == "middle" {
			prepare.Assignments[i].Cell = admission.Cell
			prepare.Assignments[i].Node = admission.Node
		}
	}
	split := c.applyPlan(c.west, prepare)
	requireStickyResizeTopology(t, initial, split, prepare)
	awaitStickyResizeReady(t, c, childURL, http.StatusOK)

	first := c.spawn(childURL, "sticky-failover-drained-first", childX)
	second := c.spawn(childURL, "sticky-failover-held-at-commit", childX)
	heat := c.spawn(childURL, "sticky-failover-released-heat", childX)
	watched.Store(uint64(second.Entity))
	checkpoint := haCommand(second.Entity, "sticky-failover-original-operation", "checkpoint", "retained")
	requireAuthority(t, c.awaitCommand(c.west, checkpoint), second.Entity, admission.Node, second.Epoch)

	// These timers supply actual V4 load. Removing the disposable child
	// actor drops it below Low while the independent east stays above Low.
	for _, work := range []struct {
		target foundation.EntityID
		count  int
	}{{second.Entity, 1}, {heat.Entity, 3}, {east.Entity, 3}} {
		for i := range work.count {
			id := fmt.Sprintf("sticky-failover-pending-%d-%d", work.target, i)
			timer := mesh.TimerRequest{ID: id, At: time.Now().UTC().Add(time.Hour),
				Command: haCommand(work.target, id, "pending", "preserve").Command}
			if err := c.call(ctx, c.west, "/v2/timer", timer, nil); err != nil {
				t.Fatal(err)
			}
		}
	}
	before, placed := resizePlacement(t, c, store, second.Entity)
	beforeFirst, _ := resizePlacement(t, c, store, first.Entity)
	operationID := "command:" + checkpoint.ID
	priorOperation, err := store.InspectOperations(ctx, second.Entity, []string{operationID})
	if err != nil || len(priorOperation.Receipts) != 1 || !priorOperation.Receipts[0].Found ||
		priorOperation.Receipts[0].Outcome != authority.Applied {
		t.Fatalf("original command did not produce a durable applied receipt: %+v %v", priorOperation, err)
	}
	awaitStickyBalanceLoad(t, c, childURL, before.Authority, placed.TopologyRevision, 4, childX)
	awaitStickyBalanceLoad(t, c, c.east, east, placed.TopologyRevision, 3, eastX)

	// Only the idle preferred standby and west run the balancer. The
	// existing east Worker stays available to witness the merge assignment.
	c.config.BalanceLeader = preferred
	c.config.BalanceFailover = true
	c.config.BalanceInterval = 150 * time.Millisecond
	c.config.BalancePolicy = &balance.Policy{MinSize: 4, MaxCells: 3, Cooldown: 200 * time.Millisecond,
		High: 8, Low: 2, Hysteresis: 0.5, Weights: balance.Weights{Events: 1}}
	raw, err := json.Marshal(c.config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(c.configPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	readRole := func(ctx context.Context, expected foundation.NodeID) (mesh.Identity, authoritykv.Value, error) {
		role, found, err := kv.Get(ctx, roleKey)
		if err != nil || !found || role.LeaseID == 0 {
			return mesh.Identity{}, role, fmt.Errorf("no leased role: %v", err)
		}
		var actor mesh.Identity
		if err := json.Unmarshal(role.Data, &actor); err != nil {
			return mesh.Identity{}, role, err
		}
		member, found, err := kv.Get(ctx, prefix+"members/"+part(string(actor.Node)))
		if err != nil || !found || actor.Node != expected || member.LeaseID != role.LeaseID || store.CheckMember(ctx, actor) != nil {
			return mesh.Identity{}, role, fmt.Errorf("role holder=%+v role lease=%d member lease=%d: %v", actor, role.LeaseID, member.LeaseID, err)
		}
		return actor, role, nil
	}

	preferredURL := "http://" + authorityAddresses(t, 1)[0]
	coordinator := startGeometryWorker(c, "sticky-drain-leased-coordinator", string(preferred), preferredURL, c.store)
	var previous mesh.Identity
	var oldRole authoritykv.Value
	waitFor(t, ctx, "idle standby owns the actual leased role", func(ctx context.Context) error {
		var err error
		previous, oldRole, err = readRole(ctx, preferred)
		return err
	})
	detachNativeWorker(t, c.westProcess)
	c.westProcess = c.startWorkerAtStore("sticky-drain-successor", "west", gate.endpoint)
	awaitStickyResizeReady(t, c, c.west, http.StatusOK)
	gate.armed.Store(true)
	c.awaitCommand(c.east, mesh.CommandRequest{ID: "sticky-failover-trigger-drain",
		Command: entity.Command{Target: heat.Entity, Kind: entity.Despawn}})
	select {
	case <-gate.reached:
	case <-ctx.Done():
		t.Fatal("automatic drain did not reach its fenced Commit")
	}

	job, found, err := store.StickyBalance(ctx)
	if err != nil || !found || job.Split || job.Plan.ID == "" || job.Plan.ExpectedVersion != split.Version ||
		job.Processed == 0 || job.Cursor != first.Entity || job.Source.Node != admission.Node || job.Target.Node != "west" {
		t.Fatalf("missing partially processed durable merge: %+v %v", job, err)
	}
	migrationID := authority.OffloadMigrationID(authority.StickyBalanceMigrationID(job.Revision, second.Entity))
	receiptKey := strings.TrimSuffix(prefix, "/") + geometryReceiptSuffix(job.Plan.ID)
	wantSlot := fmt.Sprintf("%x/%s", uint64(second.Entity), part(migrationID))
	assertHeld := func() authoritykv.Value {
		t.Helper()
		pending, present, err := store.StickyBalance(ctx)
		if err != nil || !present || !reflect.DeepEqual(job, pending) {
			t.Fatalf("held drain changed its job or cursor: %+v %v", pending, err)
		}
		row, err := store.Get(ctx, second.Entity)
		if err != nil || row.Authority != before.Authority || row.Fencing != before.Fencing ||
			!reflect.DeepEqual(row.State, before.State) || !reflect.DeepEqual(row.Timers, before.Timers) ||
			row.Migration == nil || row.Migration.ID != migrationID || row.Migration.Stage != authority.Committing {
			t.Fatalf("terminal write was not preceded by an exact fenced offload: %+v %v", row, err)
		}
		slot, found, err := kv.Get(ctx, slotKey)
		if err != nil || !found || slot.Revision <= job.Revision || string(slot.Data) != wantSlot {
			t.Fatalf("pending job does not occupy the expected offload slot: %+v %v", slot, err)
		}
		if _, found, err := kv.Get(ctx, receiptKey); found || err != nil {
			t.Fatalf("held merge already has a publication receipt: found=%t err=%v", found, err)
		}
		top, err := store.Topology(ctx)
		if err != nil || !reflect.DeepEqual(top, split) {
			t.Fatalf("undrained source was removed from the active topology: %+v %v", top, err)
		}
		return slot
	}
	oldSlot := assertHeld()
	drainedFirst, _ := resizePlacement(t, c, store, first.Entity)
	if drainedFirst.Authority.Node != "west" || drainedFirst.Authority.Epoch != beforeFirst.Authority.Epoch+1 ||
		drainedFirst.Fencing == beforeFirst.Fencing || drainedFirst.Migration == nil {
		t.Fatalf("durable cursor did not follow a committed first offload: %+v", drainedFirst)
	}
	firstReceipt, err := store.InspectMigration(ctx, first.Entity, drainedFirst.Migration.ID)
	if err != nil || firstReceipt.Evidence != authority.MigrationEvidenceTerminal ||
		firstReceipt.Metadata == nil || firstReceipt.Metadata.Stage != authority.Committed ||
		firstReceipt.Revision >= job.Revision || firstReceipt.Metadata.SourceEpoch != beforeFirst.Authority.Epoch ||
		firstReceipt.Metadata.TargetEpoch != drainedFirst.Authority.Epoch {
		t.Fatalf("missing first offload terminal receipt: %+v %v", firstReceipt, err)
	}
	if actor, role, err := readRole(ctx, preferred); err != nil || actor != previous || role.Revision != oldRole.Revision {
		t.Fatalf("fault point lost the original coordinator: %+v %+v %v", actor, role, err)
	}

	if err := coordinator.command.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-coordinator.done:
	case <-ctx.Done():
		t.Fatal("SIGKILL did not terminate the leased coordinator")
	}
	status, ok := coordinator.command.ProcessState.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("coordinator did not exit by SIGKILL: %v", coordinator.waitErr)
	}
	guardCommand := haCommand(east.Entity, "sticky-drain-during-fault", "guard", "applied")
	requireAuthority(t, c.awaitCommand(c.west, guardCommand), east.Entity, east.Node, east.Epoch)
	guardReceipt, err := store.InspectOperations(ctx, east.Entity, []string{"command:" + guardCommand.ID})
	if err != nil || guardReceipt.Node != east.Node || guardReceipt.Epoch != east.Epoch ||
		len(guardReceipt.Receipts) != 1 || !guardReceipt.Receipts[0].Found ||
		guardReceipt.Receipts[0].Outcome != authority.Applied || guardReceipt.Receipts[0].Owner != east.Node ||
		guardReceipt.Receipts[0].Revision <= oldSlot.Revision {
		t.Fatalf("unrelated routed write did not produce an east receipt while drain was held: %+v %v", guardReceipt, err)
	}
	var successor mesh.Identity
	var newRole authoritykv.Value
	waitFor(t, ctx, "west acquires role on a different live lease", func(ctx context.Context) error {
		var err error
		successor, newRole, err = readRole(ctx, "west")
		if err != nil {
			return err
		}
		if newRole.LeaseID == oldRole.LeaseID || newRole.Revision <= oldSlot.Revision ||
			!errors.Is(store.CheckMember(ctx, previous), authority.ErrNoMember) {
			return fmt.Errorf("old coordinator still passes the lease fence: previous=%+v next=%+v", oldRole, newRole)
		}
		return nil
	})
	if held := assertHeld(); !reflect.DeepEqual(oldSlot, held) {
		t.Fatalf("lease replacement modified the in-flight offload: %+v -> %+v", oldSlot, held)
	}
	gate.allow()

	var merged mesh.Topology
	waitFor(t, ctx, "same durable drain completes after lease turnover", func(ctx context.Context) error {
		var err error
		merged, err = store.Topology(ctx)
		if err != nil || merged.ChangeID != job.Plan.ID || merged.Version != split.Version+1 {
			return fmt.Errorf("waiting for original ChangeID %q: %+v %v", job.Plan.ID, merged, err)
		}
		return nil
	})
	requireStickyResizeTopology(t, split, merged, mesh.TopologyPlan{Assignments: initial.Assignments})
	awaitStickyResizeReady(t, c, childURL, http.StatusServiceUnavailable)
	final, finalPlacement := resizePlacement(t, c, store, second.Entity)
	if final.Authority.Node != successor.Node || final.Authority.Incarnation != successor.Incarnation ||
		final.Authority.Cell != "west" || final.Authority.Epoch != before.Authority.Epoch+1 ||
		final.Fencing == before.Fencing || finalPlacement.Cell != "west" ||
		!reflect.DeepEqual(final.State, before.State) || !reflect.DeepEqual(final.Timers, before.Timers) ||
		final.Migration == nil || final.Migration.ID != migrationID {
		t.Fatalf("successor lost the original migration identity, data or fence: %+v %+v", final, finalPlacement)
	}
	terminal, err := store.InspectMigration(ctx, second.Entity, migrationID)
	if err != nil || terminal.Evidence != authority.MigrationEvidenceTerminal || terminal.Metadata == nil ||
		terminal.Metadata.Stage != authority.Committed || terminal.Metadata.Source.Node != admission.Node ||
		terminal.Metadata.Source.Incarnation != before.Authority.Incarnation || terminal.Metadata.SourceCell != admission.Cell ||
		terminal.Metadata.Target != successor || terminal.Metadata.TargetCell != final.Authority.Cell ||
		terminal.Metadata.SourceEpoch != before.Authority.Epoch || terminal.Metadata.TargetEpoch != final.Authority.Epoch ||
		terminal.Metadata.GeometryVersion != split.EffectiveGeometryVersion() || terminal.Revision <= newRole.Revision ||
		terminal.Revision >= finalPlacement.TopologyRevision {
		t.Fatalf("terminal stamp does not prove one committed drain before merge publication: %+v %v", terminal, err)
	}
	staleState, err := entity.Restore(before.State)
	if err != nil {
		t.Fatal(err)
	}
	if err := staleState.Apply(haCommand(second.Entity, "", "stale", "must-not-write").Command); err != nil {
		t.Fatal(err)
	}
	oldWriter := mesh.Identity{Node: before.Authority.Node, Incarnation: before.Authority.Incarnation}
	if err := store.CheckMember(ctx, oldWriter); err != nil {
		t.Fatalf("drained source must remain a live member to check the retired authority: %v", err)
	}
	if _, err := store.Commit(ctx, oldWriter, before, authority.Update{State: staleState.Snapshot(), Timers: before.Timers}); !errors.Is(err, authority.ErrFenced) || errors.Is(err, authority.ErrPlacementMode) {
		t.Fatalf("expected a true old-writer fence, got %v", err)
	}
	if after, err := store.InspectMigration(ctx, first.Entity, firstReceipt.ID); err != nil || !reflect.DeepEqual(firstReceipt, after) {
		t.Fatalf("takeover rewrote the first immutable offload receipt: %+v %v", after, err)
	}
	firstAfter, _ := resizePlacement(t, c, store, first.Entity)
	if !sameStickyBalanceRecord(drainedFirst, firstAfter) ||
		firstAfter.Authority.Epoch != drainedFirst.Authority.Epoch {
		t.Fatalf("takeover moved the already-drained first entity again: %+v", firstAfter)
	}
	for _, key := range []string{slotKey, prefix + "sticky-balance"} {
		if _, found, err := kv.Get(ctx, key); found || err != nil {
			t.Fatalf("published merge left pending durable state at %q: found=%t err=%v", key, found, err)
		}
	}
	published, found, err := kv.Get(ctx, receiptKey)
	if err != nil || !found || published.Revision != finalPlacement.TopologyRevision {
		t.Fatalf("original ChangeID lacks an atomic merge receipt: %+v %v", published, err)
	}
	if replay := c.applyPlan(c.west, job.Plan); !reflect.DeepEqual(replay, merged) {
		t.Fatalf("explicit replay did not return the original auto-merge result: %+v", replay)
	}
	if same, found, err := kv.Get(ctx, receiptKey); err != nil || !found || !reflect.DeepEqual(same, published) {
		t.Fatalf("replay rewrote immutable topology receipt: %+v %v", same, err)
	}
	requireAuthority(t, c.awaitCommand(c.west, checkpoint), second.Entity, "west", final.Authority.Epoch)
	afterOperation, err := store.InspectOperations(ctx, second.Entity, []string{operationID})
	if err != nil || len(afterOperation.Receipts) != 1 || afterOperation.Receipts[0] != priorOperation.Receipts[0] {
		t.Fatalf("takeover or routed replay rewrote the original operation receipt: %+v %v", afterOperation, err)
	}
	c.awaitTopologyViews(c.east, map[foundation.EntityID]float64{
		anchor.Entity: leftX, first.Entity: childX, second.Entity: childX, east.Entity: eastX,
	})
	t.Logf("SIGKILL %s; leased role revisions %d -> %d, east guard receipt %d, ChangeID %s cursor %d, drain Commit %d, merge receipt %d, Entity Epoch %d -> %d",
		previous.Node, oldRole.Revision, newRole.Revision, guardReceipt.Receipts[0].Revision, job.Plan.ID, job.Cursor,
		terminal.Revision, published.Revision, before.Authority.Epoch, final.Authority.Epoch)
}
