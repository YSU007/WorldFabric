package distributed_test

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/gateway"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeStickyMotionPageStandbyRecoversLatestPageAndGatewaySessions(t *testing.T) {
	t.Run("wire-v1", func(t *testing.T) { testNativeStickyMotionPageStandby(t, 1) })
	t.Run("guarded-wire-v2", func(t *testing.T) { testNativeStickyMotionPageStandby(t, 2) })
}

func testNativeStickyMotionPageStandby(t *testing.T, wireVersion uint32) {
	t.Helper()
	guarded := wireVersion == 2
	ha := startHACluster(t, func(config *mesh.Config) {
		configureLeaseFailover(config)
		config.DurableStickyOwnership = true
		config.StickyMotionPages, config.StickyMotionMarkerDelta = true, true
		config.ScopedWorkIndex, config.RevisionedWorkIndex = true, true
		setGuardedMotionPageV2(config, guarded)
		config.CacheMaxAge = 35 * time.Millisecond
		config.AdminToken = "compact-motion-standby-native-admin"
	})
	c := ha.authorityCluster
	ctx, cancel := context.WithTimeout(c.ctx, 55*time.Second)
	defer cancel()
	kv, _ := failoverStore(t, c.config, strings.Split(ha.endpoints(), ","))
	namespace := authority.Namespace(c.config.World, c.config.Space)
	store, err := authority.OpenExistingMotionPageTopology(ctx, kv, namespace)
	if err != nil {
		t.Fatal(err)
	}
	part := func(value string) string { return base64.RawURLEncoding.EncodeToString([]byte(value)) }
	prefix := "authority/" + part(namespace) + "/"
	initial, err := store.TopologyState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	workSchema, found, err := kv.Get(ctx, prefix+"work-schema")
	if err != nil || !found || !slices.Equal(workSchema.Data, []byte{2}) {
		t.Fatalf("expected revisioned work schema v2 for sticky marker delta: %+v %v", workSchema, err)
	}
	primaryMember, err := store.Member(ctx, "west")
	if err != nil {
		t.Fatal(err)
	}
	priorActor := mesh.Identity{Node: primaryMember.Node, Incarnation: primaryMember.Incarnation}

	// Only the standby uses these gates. Every acknowledged read and write
	// still goes to the real three-voter quorum.
	probe := *c
	probe.store = ha.members[0].clientURL
	upstream := probe.store
	var lostPageACK *etcdPutGate
	var faultEntity atomic.Uint64
	if guarded {
		// Drop the response for one confirmed authority batch inside a
		// window. Its source rows must not be transferred again on retry.
		matchBatch := func(key string) bool {
			return key == fmt.Sprintf("%smotion-records/v1/%x", prefix, faultEntity.Load())
		}
		lostPageACK = startMatchingEtcdPutGate(t, upstream, matchBatch, 0, true)
		upstream = lostPageACK.endpoint
	}
	matchReceipt := func(key string) bool { return strings.HasPrefix(key, prefix+"topology-changes/") }
	lostACK := startMatchingEtcdPutGate(t, upstream, matchReceipt, 0, true)
	publication := startMatchingEtcdPutGate(t, lostACK.endpoint, matchReceipt, 0, false)
	spareURL := "http://" + authorityAddresses(t, 1)[0]
	startGeometryWorker(c, "compact-standby", "spare-west", spareURL, publication.endpoint)
	spare, err := store.Member(ctx, "spare-west")
	if err != nil || spare.Incarnation == "" || spare.Endpoint != spareURL || spare.Cell != "west" {
		t.Fatalf("standby has no live attachment: %+v %v", spare, err)
	}
	spareActor := mesh.Identity{Node: spare.Node, Incarnation: spare.Incarnation}

	address := authorityAddresses(t, 1)[0]
	gatewayURL := "http://" + address
	const joinToken = "compact-motion-standby-join"
	process := startService(t, c.work, "compact-standby-gateway", buildGateway(t, c),
		"-listen", address, "-mesh", c.configPath, "-worlds", c.west+","+c.east, "-join-token", joinToken,
		"-retain-remote-regions", "-npc=false", "-max-sessions", "2", "-session-idle-ttl", "1m")
	waitHealthy(t, ctx, "gateway in compact standby fixture", c.client, gatewayURL, process)
	join := func(name string, x float64) gateway.JoinResponse {
		t.Helper()
		var session gateway.JoinResponse
		request := profile.JoinRequest{Name: name, Position: foundation.Vec2{X: x}}
		if err := mesh.Call(ctx, c.client, gatewayURL, "/v1/join", joinToken, request, &session); err != nil ||
			session.Token == "" || session.Entity == 0 {
			t.Fatalf("open %s Gateway session: entity=%d error=%v", name, session.Entity, err)
		}
		return session
	}
	traveler, observer := join("compact-west-traveler", -0.04), join("compact-east-observer", 4)
	id := traveler.Entity
	var cohort []mesh.Authority
	if guarded {
		for range 61 {
			var actor mesh.Authority
			if err := c.call(ctx, c.west, "/v1/spawn", entity.Spec{Kind: "stationary", Position: foundation.Vec2{X: -8}}, &actor); err != nil {
				t.Fatal(err)
			}
			cohort = append(cohort, actor)
		}
		faultEntity.Store(uint64(cohort[32].Entity))
	}
	baseKey := prefix + fmt.Sprintf("motion-records/v1/%x", uint64(id))
	cohortKey := func(node foundation.NodeID) string {
		return part(string(node)) + fmt.Sprintf("/%x", (uint64(id)-1)/128)
	}
	pageKey := func(node foundation.NodeID) string {
		return prefix + "motion-pages/v1/" + cohortKey(node)
	}
	requireGuardAt := func(node foundation.NodeID, revision int64) {
		t.Helper()
		key := prefix + "motion-base-guards/v1/" + cohortKey(node)
		guard, found := historicalMotionPageKey(t, &probe, ctx, key, revision)
		if !found || guard.Revision != revision || !slices.Equal(guard.Data, []byte{1}) {
			t.Fatalf("base write did not advance %s guard in revision %d: %+v", node, revision, guard)
		}
	}
	observerBefore := failoverRecord(t, ctx, store, observer.Entity)
	requireAuthority(t, observerBefore.Authority, observer.Entity, "east", 1)

	private := mesh.CommandRequest{ID: "compact-standby-private", Command: entity.Command{
		Target: id, Kind: entity.SetComponent, Key: "compact-private", Component: entity.Component{Data: []byte("stored only")},
	}}
	requireAuthority(t, c.awaitCommand(c.east, private), id, "west", 1)
	timer := mesh.TimerRequest{ID: "compact-standby-pending", At: time.Now().UTC().Add(time.Hour),
		Command: haCommand(id, "", "arrival", "still scheduled").Command}
	schedule := func() {
		t.Helper()
		if err := c.call(ctx, c.east, "/v2/timer", timer, nil); err != nil {
			t.Fatal(err)
		}
	}
	if !guarded {
		schedule()
	}
	compatibility := "earlier_compact_worker"
	if guarded {
		compatibility = "wire_v1_standby_worker"
	}
	t.Run(compatibility, func(t *testing.T) {
		config := c.config
		binary := os.Getenv("DWE_TEST_PRE_STANDBY_COMPACT_WORLDD")
		if guarded {
			binary = c.world
			setGuardedMotionPageV2(&config, false)
		} else {
			if binary == "" {
				t.Skip("set DWE_TEST_PRE_STANDBY_COMPACT_WORLDD to a compact Worker built before standby support")
			}
			config.Standby = nil // Earlier compact Workers only start with a fixed layout.
		}
		data, err := json.Marshal(config)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(c.work, "earlier-compact-worker.json")
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		compat := *c
		compat.store = ha.endpoints()
		requireWorkerRejectsMode(t, &compat, store, path, binary, "namespace placement write mode changed",
			failoverRecord(t, ctx, store, id))
	})
	input := func(ctx context.Context, request profile.InputRequest) error {
		return mesh.Call(ctx, c.client, gatewayURL, "/v1/input", traveler.Token, request, nil)
	}
	move := profile.InputRequest{ID: "compact-standby-move", Velocity: foundation.Vec2{X: 1}}
	if err := input(ctx, move); err != nil {
		t.Fatal(err)
	}
	afterFault := profile.InputRequest{ID: "compact-standby-resume", Velocity: foundation.Vec2{X: 2}}
	duringFault := profile.InputRequest{ID: "compact-standby-held-write", Velocity: foundation.Vec2{X: 3}}
	const staleID = "compact-former-primary-epoch"
	ids := []string{"command:" + private.ID, "schedule:" + timer.ID, nativeTLSInputReceipt(id, move.ID)}
	if guarded {
		// The first input starts a stationary mover. A subsequent guarded
		// input can share its receipt with motion before a timer is attached.
		followup := profile.InputRequest{ID: "compact-standby-motion-input", Velocity: foundation.Vec2{X: 1.5}}
		if err := input(ctx, followup); err != nil {
			t.Fatal(err)
		}
		nextID := nativeTLSInputReceipt(id, followup.ID)
		ops, err := store.InspectOperations(ctx, id, []string{nextID})
		if err != nil || len(ops.Receipts) != 1 || !ops.Receipts[0].Found || ops.Receipts[0].Outcome != authority.Applied {
			t.Fatalf("missing applied guarded input receipt: %+v %v", ops, err)
		}
		receipt := ops.Receipts[0]
		value, found := historicalMotionPageKey(t, &probe, ctx, baseKey, receipt.Revision)
		var base authority.Record
		if !found || value.Revision != receipt.Revision || json.Unmarshal(value.Data, &base) != nil ||
			base.State.Velocity != followup.Velocity || base.State.Version != receipt.Version+1 ||
			base.State.ViewVersion != receipt.ViewVersion+1 {
			t.Fatalf("guarded input receipt and motion step did not share a base write: receipt=%+v base=%+v", receipt, base)
		}
		requireGuardAt(priorActor.Node, receipt.Revision)
		ids = append(ids, nextID)
		schedule()
	}
	priorCount := len(ids)
	ids = append(ids, nativeTLSInputReceipt(id, afterFault.ID), "command:"+staleID)
	if guarded {
		ids = append(ids, nativeTLSInputReceipt(id, duringFault.ID))
	}
	inspect := func() authority.OperationInspection {
		t.Helper()
		operations, err := store.InspectOperations(ctx, id, ids)
		if err != nil || len(operations.Receipts) != len(ids) {
			t.Fatalf("read exactly the selected original receipts: %+v %v", operations, err)
		}
		return operations
	}
	priorReceipts := inspect().Receipts
	for i, receipt := range priorReceipts {
		if receipt.ID != ids[i] || receipt.Found != (i < priorCount) ||
			(i < priorCount && (receipt.Outcome != authority.Applied || receipt.Owner != "west" || receipt.Epoch != 1)) {
			t.Fatalf("unexpected original receipt %d: %+v", i, receipt)
		}
	}

	type streamState struct {
		ack, position uint64
	}
	observe := func(session gateway.JoinResponse, stream *streamState, minimum authority.Record) {
		t.Helper()
		waitFor(t, ctx, "the original Gateway stream sees one current traveler position", func(ctx context.Context) error {
			var frame gateway.ObserveResponse
			request := gateway.ObserveRequest{Ack: stream.ack}
			if err := mesh.Call(ctx, c.client, gatewayURL, "/v1/observe", session.Token, request, &frame); err != nil {
				return err
			}
			if frame.PositionSequence <= stream.position {
				t.Fatalf("Gateway position stream regressed: %d after %d", frame.PositionSequence, stream.position)
			}
			stream.position = frame.PositionSequence
			if frame.Reliable != nil {
				if frame.Reliable.Sequence <= stream.ack || (stream.ack != 0 && frame.Reliable.Reset) {
					t.Fatal("original Gateway reliable stream reset or regressed")
				}
				stream.ack = frame.Reliable.Sequence
				for _, change := range frame.Reliable.Changes {
					if change.Entity == id && change.State != nil && change.State.Components["compact-private"] != nil {
						t.Fatal("Gateway exposed an authority-only component")
					}
				}
			}
			matches, current := 0, false
			for _, position := range frame.Positions {
				if position.Entity == id {
					matches++
					current = position.Position.X >= minimum.State.Position.X &&
						position.Position.Y == 0 && position.Version >= minimum.State.ViewVersion
				}
			}
			if matches != 1 || !current || stream.ack == 0 {
				return fmt.Errorf("waiting for one live traveler projection, got %d", matches)
			}
			return nil
		})
	}
	awaitPage := func(node foundation.NodeID, epoch foundation.Epoch, minX float64) authority.Record {
		t.Helper()
		var row authority.Record
		waitFor(t, ctx, "stable page position on "+string(node), func(ctx context.Context) error {
			var placement authority.SpatialPlacement
			var err error
			row, placement, err = store.GetActivePlacement(ctx, id)
			if err != nil {
				return err
			}
			if row.Authority.Node != node || row.Authority.Epoch != epoch || row.Authority.Cell != "west" ||
				placement.Cell != "east" || row.State.Position.X <= minX ||
				placement.GeometryVersion != initial.Topology.EffectiveGeometryVersion() {
				return fmt.Errorf("waiting for advancing remote position: authority=%+v position=%+v placement=%+v",
					row.Authority, row.State.Position, placement)
			}
			page, found := historicalMotionPageKey(t, &probe, ctx, pageKey(node), row.Revision)
			if !found || page.Revision != row.Revision {
				return fmt.Errorf("position has not advanced from its page at revision %d", row.Revision)
			}
			if len(page.Data) < 4 || binary.BigEndian.Uint32(page.Data) != wireVersion {
				t.Fatalf("Worker %s did not write a wire v%d page at revision %d", node, wireVersion, row.Revision)
			}
			return nil
		})
		return row
	}
	west := awaitPage("west", 1, 0.05)
	var travelerStream, observerStream streamState
	observe(traveler, &travelerStream, west)
	observe(observer, &observerStream, west)
	priorTravelerSeq, priorObserverSeq := travelerStream.position, observerStream.position

	publication.armed.Store(true)
	lostACK.armed.Store(true)
	if lostPageACK != nil {
		lostPageACK.armed.Store(true)
	}
	c.westProcess.stop()
	status, ok := c.westProcess.command.ProcessState.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("active owner did not exit by SIGKILL: %v", c.westProcess.waitErr)
	}
	held := failoverRecord(t, ctx, store, id)
	heldPage, found := historicalMotionPageKey(t, &probe, ctx, pageKey("west"), held.Revision)
	oldBase, baseFound := historicalMotionPageKey(t, &probe, ctx, baseKey, held.Revision)
	if !found || !baseFound || heldPage.Revision != held.Revision || oldBase.Revision >= held.Revision ||
		held.Authority != west.Authority || held.State.Position.X < west.State.Position.X ||
		len(held.Timers) != 1 || held.Timers[0].ID != timer.ID || string(held.State.Components["compact-private"].Data) != "stored only" {
		t.Fatalf("did not lose west after a durable page-only update: row=%+v base=%d page=%d", held, oldBase.Revision, heldPage.Revision)
	}
	awaitGate := func(ch <-chan struct{}, reason string) {
		t.Helper()
		deadline, stop := context.WithTimeout(ctx, 12*time.Second)
		defer stop()
		select {
		case <-ch:
		case <-deadline.Done():
			t.Fatalf("%s: %v", reason, deadline.Err())
		}
	}
	if lostPageACK != nil {
		awaitGate(lostPageACK.dropped, "standby did not lose a committed page acknowledgement")
	}
	awaitGate(publication.reached, "standby did not stage before publication")
	if err := store.CheckMember(ctx, priorActor); !errors.Is(err, authority.ErrNoMember) {
		t.Fatalf("standby staged before the source lease expired: %v", err)
	}
	pending, present, err := kv.Get(ctx, prefix+"standby-recovery")
	var progress struct {
		Plan    mesh.TopologyPlan
		Target  mesh.Identity
		Scanned bool
	}
	if err != nil || !present || json.Unmarshal(pending.Data, &progress) != nil || !progress.Scanned ||
		progress.Target != spareActor || progress.Plan.ID == "" || progress.Plan.ExpectedVersion != initial.Topology.Version {
		t.Fatalf("missing original durable standby plan: %+v %v", progress, err)
	}
	receiptPrefix := prefix + "topology-changes/"
	receiptKey := receiptPrefix + part(progress.Plan.ID)
	staged := failoverRecord(t, ctx, store, id)
	stagedBase, present := historicalMotionPageKey(t, &probe, ctx, baseKey, staged.Revision)
	var decoded authority.Record
	if !present || json.Unmarshal(stagedBase.Data, &decoded) != nil {
		t.Fatal("missing physical standby base before publication")
	}
	decoded.Revision = stagedBase.Revision
	if staged.Authority.Node != spare.Node || staged.Authority.Incarnation != spare.Incarnation ||
		staged.Authority.Epoch != held.Authority.Epoch+1 || staged.Fencing == held.Fencing ||
		staged.Revision <= held.Revision || !reflect.DeepEqual(staged, decoded) ||
		!reflect.DeepEqual(staged.State, held.State) || !reflect.DeepEqual(staged.Timers, held.Timers) {
		t.Fatalf("staging did not materialize latest absolute position, timer and private state: held=%+v staged=%+v", held, staged)
	}
	if guarded {
		requireGuardAt(priorActor.Node, staged.Revision)
		requireGuardAt(spare.Node, staged.Revision)
		pageRevisions := map[int64]bool{staged.Revision: true}
		for _, original := range cohort {
			current := failoverRecord(t, ctx, store, original.Entity)
			if current.Authority.Node != spare.Node || current.Authority.Epoch != original.Epoch+1 || current.Deleted {
				t.Fatalf("ambiguous standby page skipped or rewrote an entity: original=%+v staged=%+v", original, current.Authority)
			}
			pageRevisions[current.Revision] = true
		}
		if len(pageRevisions) < 3 {
			t.Fatalf("expected multiple authority batches, got revisions %v", pageRevisions)
		}
		for revision := range pageRevisions {
			if revision >= pending.Revision {
				t.Fatalf("progress advanced before batch %d: cursor revision %d", revision, pending.Revision)
			}
		}
	}
	if _, present := historicalMotionPageKey(t, &probe, ctx, pageKey(spare.Node), staged.Revision); present {
		t.Fatal("standby moved the staged actor before authority publication")
	}
	if _, found, err := kv.Get(ctx, receiptKey); err != nil || found {
		t.Fatalf("held promotion already published its receipt: found=%t err=%v", found, err)
	}
	if _, err := store.GetActive(ctx, id); !errors.Is(err, authority.ErrFenced) && !errors.Is(err, authority.ErrFrozen) {
		t.Fatalf("held stage admitted an active owner before publication: %v", err)
	}
	if guarded {
		// The original session had a fresh west route immediately before
		// the kill. Nothing has refreshed it while publication is held.
		if err := input(ctx, duringFault); err == nil {
			t.Fatal("gateway accepted an input before standby authority publication")
		}
	}
	publication.allow()
	awaitGate(lostACK.dropped, "standby final receipt did not reach quorum before acknowledgement loss")

	promoted := awaitPage(spare.Node, held.Authority.Epoch+1, staged.State.Position.X)
	topology, err := store.TopologyState(ctx)
	expected := slices.Clone(initial.Topology.Assignments)
	for i := range expected {
		if expected[i].Cell == spare.Cell {
			expected[i].Node, expected[i].Zone = spare.Node, c.config.Standby[0].Zone
		}
	}
	if err != nil || topology.Topology.ChangeID != progress.Plan.ID || topology.Topology.Version != initial.Topology.Version+1 ||
		topology.Topology.EffectiveGeometryVersion() != initial.Topology.EffectiveGeometryVersion() ||
		topology.Topology.Bounds != initial.Topology.Bounds || !slices.Equal(expected, topology.Topology.Assignments) ||
		staged.Revision >= topology.Revision || topology.Revision >= promoted.Revision ||
		promoted.Authority != staged.Authority || promoted.Fencing != staged.Fencing ||
		!reflect.DeepEqual(promoted.Timers, held.Timers) {
		t.Fatalf("publishing the original receipt did not activate one unchanged-geometry standby: %+v %v", topology, err)
	}

	resume := func(ctx context.Context) {
		t.Helper()
		waitFor(t, ctx, "the same traveler session writes on the promoted standby", func(ctx context.Context) error {
			return input(ctx, afterFault)
		})
	}
	if guarded {
		// Exercise write-only recovery before a view can refresh the
		// cached route. The old Worker stays down until after this input.
		writeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		resume(writeCtx)
	}
	observe(traveler, &travelerStream, promoted)
	observe(observer, &observerStream, promoted)
	if !guarded {
		resume(ctx)
	}
	if travelerStream.position <= priorTravelerSeq || observerStream.position <= priorObserverSeq {
		t.Fatal("original Gateway sessions lost their observed sequence progress")
	}
	if _, err := store.Commit(ctx, priorActor, held, authority.Update{State: held.State, Timers: held.Timers}); !errors.Is(err, authority.ErrFenced) || errors.Is(err, authority.ErrPlacementMode) {
		t.Fatalf("old page writer was not fenced by ownership: %v", err)
	}
	c.westProcess = ha.startWorld("former-compact-primary", "west")
	requireGeometryStaleWriter(t, c, c.west, held, staleID)
	if err := c.call(ctx, c.west, "/v1/spawn", entity.Spec{Kind: "disallowed", Position: foundation.Vec2{X: -4}}, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("former primary spawned a second Real after rejoining: %v", err)
	}
	if err := input(ctx, move); err != nil {
		t.Fatalf("previous input did not replay through original Gateway: %v", err)
	}
	final := inspect()
	fresh := final.Receipts[priorCount]
	if final.Node != spare.Node || final.Epoch != promoted.Authority.Epoch || final.Velocity != afterFault.Velocity ||
		!slices.Equal(final.Receipts[:priorCount], priorReceipts[:priorCount]) || !fresh.Found || fresh.Owner != spare.Node ||
		fresh.Epoch != promoted.Authority.Epoch || fresh.Outcome != authority.Applied ||
		fresh.Revision <= topology.Revision || final.Receipts[priorCount+1].Found {
		t.Fatalf("lost or reapplied a prior operation, or stale writer consumed receipt: %+v", final)
	}
	if guarded && final.Receipts[priorCount+2].Found {
		t.Fatalf("the failed input during held publication acquired a receipt: %+v", final.Receipts[priorCount+2])
	}
	receipts, err := kv.List(ctx, receiptPrefix)
	var receipt struct {
		Result mesh.Topology
		Failed foundation.NodeID `json:"failed_node"`
	}
	if err != nil || len(receipts) != 1 || receipts[0].Key != receiptKey || receipts[0].Revision != topology.Revision ||
		json.Unmarshal(receipts[0].Data, &receipt) != nil || receipt.Failed != priorActor.Node ||
		!reflect.DeepEqual(receipt.Result, topology.Topology) {
		t.Fatalf("expected one terminal topology receipt for original ChangeID: %+v %v", receipts, err)
	}
	ownerMarker := func(node foundation.NodeID) string {
		return prefix + "work/v1/" + part(string(node)) + fmt.Sprintf("/%x", uint64(id))
	}
	markers, err := kv.GetMany(ctx, []string{ownerMarker(priorActor.Node), ownerMarker(spare.Node)})
	if err != nil || len(markers) != 1 || markers[0].Key != ownerMarker(spare.Node) {
		t.Fatalf("expected exactly one owner work marker: %+v %v", markers, err)
	}
	if other := failoverRecord(t, ctx, store, observer.Entity); !reflect.DeepEqual(other, observerBefore) {
		t.Fatalf("unchanged east observer was included in west standby adoption: %+v", other)
	}
	t.Logf("compact sticky standby ChangeID=%s source_page=%d staged_base=%d published_receipt=%d target_page=%d epochs=%d->%d gateway_self=%d->%d observer=%d->%d new_input_receipt=%d",
		progress.Plan.ID, held.Revision, staged.Revision, topology.Revision, promoted.Revision, held.Authority.Epoch,
		promoted.Authority.Epoch, priorTravelerSeq, travelerStream.position, priorObserverSeq, observerStream.position, fresh.Revision)
}

func setGuardedMotionPageV2(config *mesh.Config, enabled bool) {
	config.DurableMotionAckVelocity = enabled
	config.StickyMotionBaseHints = enabled
	config.StickyMotionPageGuards = enabled
	config.StickyMotionGuardReuse = enabled
	config.StickyMotionTickVelocity = enabled
	config.StickyMotionGuardedRouteHint = enabled
	config.StickyMotionGuardReuseRebase = enabled
	config.StickyMotionPageWireV2 = enabled
}
