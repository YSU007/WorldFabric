package distributed_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/balance"
	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/gateway"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeStickyBalanceSplitsOffloadsAndDrainsAfterSchedulerRestart(t *testing.T) {
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.DurableStickyOwnership, config.DurableStickyGeometry, config.DurableStickyResize = true, true, true
		config.DurableStickyBalance = true
		config.ScopedWorkIndex, config.RevisionedWorkIndex = true, true
		config.AdminToken = "sticky-balance-native-admin"
		config.MemberLeaseTTL = 3 * time.Second
	})
	initial := c.topology(c.west)
	kv, _ := failoverStore(t, c.config, []string{c.store})
	// Pin the current placement mode so direct stale-writer checks reach
	// the entity authority fence used by live Workers.
	store, err := authority.OpenStickyBalanceTopology(c.ctx, kv,
		authority.Namespace(c.config.World, c.config.Space), initial, c.config.Standby)
	if err != nil {
		t.Fatal(err)
	}
	if !initial.StickyOwnership || len(initial.Assignments) != 2 {
		t.Fatalf("unexpected initial topology: %+v", initial)
	}

	const leftX, rightX, guardX = -24., -4., 12.
	left := c.spawn(c.west, "sticky-balance-retained", leftX)
	right := c.spawn(c.west, "sticky-balance-reassigned", rightX)
	heatLeft := c.spawn(c.west, "sticky-balance-heat-left", leftX)
	heatRight := c.spawn(c.west, "sticky-balance-heat-right", rightX)
	guard := c.spawn(c.east, "sticky-balance-guard", guardX)
	checkpoint := haCommand(right.Entity, "sticky-balance-checkpoint", "checkpoint", "retained")
	requireAuthority(t, c.awaitCommand(c.east, checkpoint), right.Entity, "west", right.Epoch)
	before, original := resizePlacement(t, c, store, right.Entity)
	leftBefore, _ := resizePlacement(t, c, store, left.Entity)

	// The existing eastern Cell stays above the merge threshold. Two hotter
	// western bins drive an X split, and the four timers in each half keep it
	// above the merge threshold while the scheduler restarts.
	for _, pressure := range []struct {
		actor mesh.Authority
		count int
	}{{heatLeft, 4}, {heatRight, 4}, {guard, 3}} {
		for i := range pressure.count {
			timer := mesh.TimerRequest{
				ID: fmt.Sprintf("sticky-balance-heat-%d-%d", pressure.actor.Entity, i),
				At: time.Now().UTC().Add(time.Hour), Command: haCommand(pressure.actor.Entity, "", "later", "pending").Command,
			}
			if err := c.call(c.ctx, c.west, "/v2/timer", timer, nil); err != nil {
				t.Fatal(err)
			}
		}
	}
	awaitStickyBalanceLoad(t, c, c.west, before.Authority, original.TopologyRevision, 8, leftX, rightX)
	awaitStickyBalanceLoad(t, c, c.east, guard, original.TopologyRevision, 3, guardX)

	admission := mesh.NodeAddRequest{Node: "zz-child", Cell: "zz-child", Zone: "sticky-balance-child-zone"}
	var admitted mesh.NodeAdmission
	if err := c.adminCall(c.ctx, c.east, mesh.NodeAddPath, admission, &admitted); err != nil ||
		admitted.NodeAddRequest != admission || admitted.Retired {
		t.Fatalf("admit idle split target: %+v %v", admitted, err)
	}
	childEndpoint := "http://" + authorityAddresses(t, 1)[0]
	startGeometryWorker(c, "sticky-balance-child", string(admission.Node), childEndpoint, c.store)
	awaitStickyResizeReady(t, c, childEndpoint, http.StatusServiceUnavailable)

	const joinToken = "sticky-balance-mmo-join"
	gatewayAddress := authorityAddresses(t, 1)[0]
	gatewayEndpoint := "http://" + gatewayAddress
	process := startService(t, c.work, "sticky-balance-mmo-gateway", buildGateway(t, c),
		"-listen", gatewayAddress, "-mesh", c.configPath, "-worlds", c.east, "-join-token", joinToken,
		"-npc=false", "-retain-remote-regions")
	waitHealthy(t, c.ctx, "MMO gateway", c.client, gatewayEndpoint, process)
	join := func(name string, x float64) gateway.JoinResponse {
		t.Helper()
		var session gateway.JoinResponse
		if err := mesh.Call(c.ctx, c.client, gatewayEndpoint, "/v1/join", joinToken,
			profile.JoinRequest{Name: name, Position: foundation.Vec2{X: x}}, &session); err != nil {
			t.Fatal(err)
		}
		return session
	}
	mover := join("balanced-mover", rightX)
	observer := join("east-observer", guardX)
	moverBefore, _ := resizePlacement(t, c, store, mover.Entity)
	requireAuthority(t, moverBefore.Authority, mover.Entity, "west", 1)
	var ack uint64
	observeMover := func(minimumVersion foundation.Version, at func(float64) bool) {
		t.Helper()
		waitFor(t, c.ctx, "retained MMO observer sees one current mover", func(ctx context.Context) error {
			var frame gateway.ObserveResponse
			if err := mesh.Call(ctx, c.client, gatewayEndpoint, "/v1/observe", observer.Token,
				gateway.ObserveRequest{Ack: ack}, &frame); err != nil {
				return err
			}
			if frame.Reliable != nil {
				ack = frame.Reliable.Sequence
			}
			seen := false
			for _, row := range frame.Positions {
				if row.Entity != mover.Entity {
					continue
				}
				if seen {
					t.Fatal("observer received two copies of the same mover")
				}
				seen = true
				if row.Version < minimumVersion || !at(row.Position.X) {
					return fmt.Errorf("stale mover position or version: %+v", row)
				}
			}
			if !seen {
				return fmt.Errorf("observation did not include the mover")
			}
			return nil
		})
	}
	observeMover(moverBefore.State.ViewVersion, func(x float64) bool { return x == rightX })
	input := func(id string, x float64) {
		t.Helper()
		if err := mesh.Call(c.ctx, c.client, gatewayEndpoint, "/v1/input", mover.Token,
			profile.InputRequest{ID: id, Velocity: foundation.Vec2{X: x}}, nil); err != nil {
			t.Fatalf("input %q on original MMO session: %v", id, err)
		}
	}
	readMover := func(owner, physicalCell foundation.CellID, epoch foundation.Epoch,
		geometry uint64, afterX float64) authority.Record {
		t.Helper()
		var row authority.Record
		waitFor(t, c.ctx, "MMO mover advances under the current balanced topology", func(ctx context.Context) error {
			var placement authority.SpatialPlacement
			var err error
			row, placement, err = store.GetActivePlacement(ctx, mover.Entity)
			if err != nil {
				return err
			}
			if row.Authority.Cell != owner || row.Authority.Node != foundation.NodeID(owner) || row.Authority.Epoch != epoch ||
				placement.Cell != physicalCell ||
				placement.GeometryVersion != geometry || row.State.Position.X <= afterX {
				return fmt.Errorf("mover authority=%+v placement=%+v x=%g", row.Authority, placement, row.State.Position.X)
			}
			return nil
		})
		return row
	}

	c.config.BalanceLeader, c.config.BalanceInterval = "east", 150*time.Millisecond
	c.config.BalancePolicy = &balance.Policy{
		MinSize: 4, MaxCells: 3, Cooldown: 250 * time.Millisecond,
		High: 6, Low: 1, Hysteresis: 0.5, Weights: balance.Weights{Events: 1},
	}
	data, err := json.Marshal(c.config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(c.configPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	restartScheduler := func(name string) mesh.Member {
		t.Helper()
		detachNativeWorker(t, c.eastProcess)
		c.eastProcess = c.startWorker(name, "east")
		awaitStickyResizeReady(t, c, c.east, http.StatusOK)
		member, err := store.Member(c.ctx, "east")
		if err != nil || member.Incarnation == "" {
			t.Fatalf("scheduler has no current membership: %+v %v", member, err)
		}
		return member
	}
	firstScheduler := restartScheduler("sticky-balance-scheduler")

	awaitOwner := func(owner foundation.NodeID, nextEpoch foundation.Epoch) (authority.Record, authority.SpatialPlacement) {
		t.Helper()
		var row authority.Record
		var placement authority.SpatialPlacement
		waitFor(t, c.ctx, "automatic sticky balance transfers to "+string(owner), func(ctx context.Context) error {
			var err error
			row, placement, err = store.GetActivePlacement(ctx, right.Entity)
			if err != nil {
				return err
			}
			if row.Authority.Node != owner || row.Authority.Epoch != nextEpoch || row.Migration == nil ||
				(row.Migration.Stage != authority.Committed && row.Migration.Stage != authority.Forwarding) {
				return fmt.Errorf("owner=%+v migration=%+v", row.Authority, row.Migration)
			}
			return nil
		})
		return row, placement
	}
	requireOffload := func(source, target authority.Record) authority.MigrationStatus {
		t.Helper()
		parts := strings.Split(target.Migration.ID, ":")
		if len(parts) != 4 {
			t.Fatalf("invalid automatic offload ID %q", target.Migration.ID)
		}
		jobRevision, err := strconv.ParseInt(parts[2], 10, 64)
		if err != nil || jobRevision <= 0 ||
			target.Migration.ID != authority.OffloadMigrationID(authority.StickyBalanceMigrationID(jobRevision, right.Entity)) {
			t.Fatalf("migration does not derive from a sticky balance job: %q", target.Migration.ID)
		}
		stamp, err := store.InspectMigration(c.ctx, right.Entity, target.Migration.ID)
		if err != nil || stamp.Evidence != authority.MigrationEvidenceTerminal || stamp.Metadata == nil ||
			stamp.Metadata.Stage != authority.Committed || stamp.Metadata.Source.Node != source.Authority.Node ||
			stamp.Metadata.Source.Incarnation != source.Authority.Incarnation || stamp.Metadata.SourceCell != source.Authority.Cell ||
			stamp.Metadata.Target.Node != target.Authority.Node || stamp.Metadata.Target.Incarnation != target.Authority.Incarnation ||
			stamp.Metadata.TargetCell != target.Authority.Cell || stamp.Metadata.SourceEpoch != source.Authority.Epoch ||
			stamp.Metadata.TargetEpoch != target.Authority.Epoch || stamp.Revision <= max(source.Revision, jobRevision) ||
			stamp.Revision > target.Revision || (target.Migration.Stage == authority.Committed && stamp.Revision != target.Revision) ||
			target.Fencing == source.Fencing || !reflect.DeepEqual(target.State, source.State) ||
			!reflect.DeepEqual(target.Timers, source.Timers) {
			t.Fatalf("offload did not retain exact state, cut the old fence and stamp its outcome: %+v %v", stamp, err)
		}
		assertTimerHandoffWriterFenced(t, c.ctx, store, source)
		return stamp
	}
	inChild, splitPlacement := awaitOwner(admission.Node, before.Authority.Epoch+1)
	split := c.topology(c.east)
	awaitStickyResizeReady(t, c, childEndpoint, http.StatusOK)
	if split.Version != initial.Version+1 || split.EffectiveGeometryVersion() != initial.EffectiveGeometryVersion()+1 ||
		len(split.Assignments) != 3 || split.ChangeID == "" || splitPlacement.Cell != admission.Cell ||
		splitPlacement.TopologyRevision <= original.TopologyRevision || inChild.Authority.Cell != admission.Cell {
		t.Fatalf("automatic split did not assign the hot half to the idle Worker: %+v %+v", split, splitPlacement)
	}
	splitStamp := requireOffload(before, inChild)
	if splitStamp.Revision <= splitPlacement.TopologyRevision {
		t.Fatalf("split offload preceded publication of the target Cell: %+v %+v", splitStamp, splitPlacement)
	}
	_, heatPlacement := resizePlacement(t, c, store, heatRight.Entity)
	awaitStickyBalanceLoad(t, c, childEndpoint, inChild.Authority, heatPlacement.TopologyRevision, 4, rightX)
	c.awaitTopologyViews(c.east, map[foundation.EntityID]float64{
		left.Entity: leftX, right.Entity: rightX, heatLeft.Entity: leftX, heatRight.Entity: rightX,
		guard.Entity: guardX, mover.Entity: rightX, observer.Entity: guardX,
	})

	// Wait for redistribution before moving across the eastern geometry.
	parked := readMover(admission.Cell, admission.Cell, moverBefore.Authority.Epoch+1,
		split.EffectiveGeometryVersion(), rightX-1)
	input("walk-into-east-after-split", 4)
	crossed := readMover(admission.Cell, "east", parked.Authority.Epoch, split.EffectiveGeometryVersion(), 0)
	if crossed.Authority != parked.Authority || crossed.Fencing != parked.Fencing ||
		crossed.State.ViewVersion <= parked.State.ViewVersion || crossed.State.Velocity.X != 4 {
		t.Fatalf("crossing changed sticky authority or lost motion: %+v", crossed)
	}
	observeMover(crossed.State.ViewVersion, func(x float64) bool { return x > 0 })

	secondScheduler := restartScheduler("sticky-balance-scheduler-reopened")
	if secondScheduler.Incarnation == firstScheduler.Incarnation || !reflect.DeepEqual(c.topology(c.east), split) {
		t.Fatalf("scheduler restart did not preserve the split with a new membership: %s -> %s", firstScheduler.Incarnation, secondScheduler.Incarnation)
	}
	stillChild, _ := resizePlacement(t, c, store, right.Entity)
	if !sameStickyBalanceRecord(stillChild, inChild) {
		t.Fatalf("scheduler restart advanced unrelated child authority: %+v", stillChild)
	}
	for _, actor := range []mesh.Authority{heatLeft, heatRight} {
		c.awaitCommand(c.east, mesh.CommandRequest{ID: fmt.Sprintf("sticky-balance-lower-%d", actor.Entity),
			Command: entity.Command{Target: actor.Entity, Kind: entity.Despawn}})
	}
	drained, _ := awaitOwner("west", inChild.Authority.Epoch+1)
	drainStamp := requireOffload(stillChild, drained)
	var merged mesh.Topology
	waitFor(t, c.ctx, "automatic sticky merge", func(ctx context.Context) error {
		var err error
		merged, err = c.readTopology(ctx, c.east)
		if err != nil {
			return err
		}
		if merged.Version != split.Version+1 || len(merged.Assignments) != 2 {
			return fmt.Errorf("expected merged topology after version %d, got %+v", split.Version, merged)
		}
		return nil
	})
	if merged.ChangeID == "" || merged.ChangeID == split.ChangeID || merged.Bounds != initial.Bounds ||
		merged.EffectiveGeometryVersion() != split.EffectiveGeometryVersion()+1 {
		t.Fatalf("merge did not publish an independent next geometry: %+v", merged)
	}
	for _, assignment := range initial.Assignments {
		if !slices.Contains(merged.Assignments, assignment) {
			t.Fatalf("merge did not restore original coverage: %+v", merged)
		}
	}
	awaitStickyResizeReady(t, c, childEndpoint, http.StatusServiceUnavailable)
	final, finalPlacement := resizePlacement(t, c, store, right.Entity)
	if !sameStickyBalanceRecord(final, drained) || finalPlacement.Cell != "west" ||
		finalPlacement.TopologyRevision <= drainStamp.Revision || drainStamp.ID == splitStamp.ID {
		t.Fatalf("merge rewrote already-drained state or removed the Cell before drain: %+v %+v", final, finalPlacement)
	}
	kept, _ := resizePlacement(t, c, store, left.Entity)
	if !reflect.DeepEqual(kept, leftBefore) {
		t.Fatalf("balance rewrote authority of anchor that never left the lower half: %+v", kept)
	}
	for _, stamp := range []authority.MigrationStatus{splitStamp, drainStamp} {
		replay, err := store.InspectMigration(c.ctx, right.Entity, stamp.ID)
		if err != nil || !reflect.DeepEqual(replay, stamp) {
			t.Fatalf("merge lost immutable migration receipt for %s: %+v %v", stamp.ID, replay, err)
		}
	}
	requireAuthority(t, c.awaitCommand(c.east, checkpoint), right.Entity, "west", final.Authority.Epoch)
	inspection, err := store.InspectOperations(c.ctx, right.Entity, []string{"command:" + checkpoint.ID})
	if err != nil || len(inspection.Receipts) != 1 ||
		!inspection.Receipts[0].Found || inspection.Receipts[0].Outcome != authority.Applied ||
		inspection.Receipts[0].Revision != before.Revision || inspection.Receipts[0].Epoch != before.Authority.Epoch {
		t.Fatalf("original ingress replay lost the original receipt: %+v %v", inspection, err)
	}
	if inspection.RecordRevision != final.Revision {
		afterReplay, _ := resizePlacement(t, c, store, right.Entity)
		if final.Migration.Stage != authority.Committed || afterReplay.Migration == nil ||
			afterReplay.Migration.Stage != authority.Forwarding || inspection.RecordRevision != afterReplay.Revision ||
			afterReplay.Revision <= final.Revision || !sameStickyBalanceRecord(afterReplay, final) {
			t.Fatalf("replaying the original command changed the drained record: %+v", inspection)
		}
	}
	mergedMover := readMover("west", "east", crossed.Authority.Epoch+1, merged.EffectiveGeometryVersion(), crossed.State.Position.X)
	if mergedMover.State.Velocity.X != 4 || mergedMover.Fencing == crossed.Fencing {
		t.Fatalf("drain failed to retain motion or invalidate child fence: %+v", mergedMover)
	}
	input("stop-with-original-session-after-merge", 0)
	settled, placed := resizePlacement(t, c, store, mover.Entity)
	if settled.Authority != mergedMover.Authority || settled.State.Velocity != (foundation.Vec2{}) || placed.Cell != "east" {
		t.Fatalf("original MMO session did not submit a stop to the merged authority: %+v %+v", settled, placed)
	}
	observeMover(settled.State.ViewVersion, func(x float64) bool { return x == settled.State.Position.X })
	c.awaitTopologyViews(c.east, map[foundation.EntityID]float64{
		left.Entity: leftX, right.Entity: rightX, guard.Entity: guardX,
		mover.Entity: settled.State.Position.X, observer.Entity: guardX,
	})
	t.Logf("automatic sticky balance geometry %d -> %d -> %d, Epoch %d -> %d -> %d, transfer revisions %d and %d",
		initial.EffectiveGeometryVersion(), split.EffectiveGeometryVersion(), merged.EffectiveGeometryVersion(),
		before.Authority.Epoch, inChild.Authority.Epoch, final.Authority.Epoch, splitStamp.Revision, drainStamp.Revision)
}

// Forwarding may advance the record revision after the immutable Commit stamp.
func sameStickyBalanceRecord(a, b authority.Record) bool {
	return a.Authority == b.Authority && a.Fencing == b.Fencing && a.Migration != nil && b.Migration != nil &&
		a.Migration.ID == b.Migration.ID && reflect.DeepEqual(a.State, b.State) && reflect.DeepEqual(a.Timers, b.Timers)
}

type stickyBalanceSample struct {
	Position foundation.Vec2
	Cost     float64
}

func awaitStickyBalanceLoad(t *testing.T, c *authorityCluster, endpoint string, actor mesh.Authority, revision int64, pending int, positions ...float64) {
	t.Helper()
	waitFor(t, c.ctx, "measured sticky balance load for "+string(actor.Node), func(ctx context.Context) error {
		var raw json.RawMessage
		if err := mesh.Call(ctx, c.client, endpoint, "/internal/v4/load", c.config.Secret, mesh.Empty{}, &raw); err != nil {
			return err
		}
		var proof struct {
			Actor            mesh.Identity
			TopologyRevision int64
			SampledAt        time.Time
			Load             struct {
				Entities struct {
					Pending   int
					Histogram []stickyBalanceSample
				}
			}
		}
		if err := json.Unmarshal(raw, &proof); err != nil {
			return err
		}
		if proof.Actor.Node != actor.Node || proof.Actor.Incarnation != actor.Incarnation || proof.TopologyRevision != revision ||
			proof.SampledAt.IsZero() || proof.Load.Entities.Pending != pending {
			return fmt.Errorf("worker load did not prove current pending work: %s", raw)
		}
		for _, x := range positions {
			if !slices.ContainsFunc(proof.Load.Entities.Histogram, func(sample stickyBalanceSample) bool {
				return sample.Position.X == x && sample.Cost > 1
			}) {
				return fmt.Errorf("worker never sampled a heated bin at x=%g: %s", x, raw)
			}
		}
		return nil
	})
}
