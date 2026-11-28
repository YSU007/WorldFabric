package distributed_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/gateway"
	"distributed_world_engine/protocol/mesh"
)

func verifyNativeTLSStandby(cluster *authorityCluster, store *authority.Store, id foundation.EntityID,
	primary *serviceProcess, spareEndpoint string, earlier []authority.InspectedReceipt,
	input func(context.Context, profile.InputRequest) error,
	observe func(func(gateway.PositionUpdate) bool) gateway.PositionUpdate,
	inspect func(...string) authority.OperationInspection, positionSequence *uint64,
) {
	t, ctx := cluster.t, cluster.ctx
	t.Helper()
	hold := profile.InputRequest{ID: "native-https-hold-before-worker-loss"}
	if err := input(ctx, hold); err != nil {
		t.Fatalf("hold the same session before returning west: %v", err)
	}
	move := moveRequest("native-https-return-to-west", id, -8)
	returned := cluster.awaitCommand(cluster.east, move)
	requireAuthority(t, returned, id, "west", earlier[1].Epoch+1)
	position := foundation.Vec2{X: -8}
	returnedRecord := failoverRecord(t, ctx, store, id)
	view := observe(func(update gateway.PositionUpdate) bool {
		return foundation.Vec2(update.Position) == position && update.Version == returnedRecord.State.ViewVersion
	})

	var discovery mesh.Discovery
	if err := mesh.Call(ctx, cluster.client, cluster.east, "/internal/v3/discover", cluster.config.Secret, mesh.Empty{}, &discovery); err != nil {
		t.Fatal(err)
	}
	var spare mesh.Member
	for _, member := range discovery.Members {
		if member.Node == "spare-west" {
			spare = member
		}
	}
	if spare.Cell != "west" || spare.Endpoint != spareEndpoint || spare.Incarnation == "" {
		t.Fatalf("the prearmed standby is missing from live TLS discovery: %+v", spare)
	}
	wantAssignments := slices.Clone(discovery.Topology.Assignments)
	for i, assignment := range wantAssignments {
		if assignment.Cell == "west" {
			if assignment.Node != "west" {
				t.Fatalf("standby acquired the Cell before a fault: %+v", assignment)
			}
			wantAssignments[i].Node = spare.Node
		}
	}
	const timerID = "native-https-standby-timer"
	command := haCommand(id, timerID, "tls-standby-arrival", "applied")
	timer := mesh.TimerRequest{ID: timerID, At: time.Now().UTC().Add(6 * time.Second), Command: command.Command}
	if err := cluster.call(ctx, cluster.east, "/v2/timer", timer, nil); err != nil {
		t.Fatalf("schedule on the primary after storage leader loss: %v", err)
	}
	held := failoverRecord(t, ctx, store, id)
	if held.Authority != returned || held.State.Position != position || held.State.Velocity != (foundation.Vec2{}) ||
		held.Fencing == "" || len(held.Timers) != 1 || held.Timers[0].ID != timerID {
		t.Fatalf("primary did not hold the exact actor and timer: %+v", held)
	}

	resume := profile.InputRequest{ID: "native-https-after-worker-loss"}
	resumeID, fireID := nativeTLSInputReceipt(id, resume.ID), "fire:"+timerID
	const staleID = "native-https-stale-primary"
	ids := []string{earlier[0].ID, earlier[1].ID, nativeTLSInputReceipt(id, hold.ID), "command:" + move.ID,
		"schedule:" + timerID, resumeID, fireID, "command:" + staleID}
	before := inspect(ids...)
	if !slices.Equal(before.Receipts[:2], earlier) || before.Node != returned.Node || before.Epoch != returned.Epoch ||
		before.RecordRevision != held.Revision || before.Position != position {
		t.Fatalf("canonical primary and historical receipts changed before the second fault: %+v", before)
	}
	const (
		priorCount = 5
		fireIndex  = priorCount + 1
		staleIndex = fireIndex + 1
	)
	for i, receipt := range before.Receipts {
		if receipt.ID != ids[i] || receipt.Found != (i < priorCount) ||
			(i < priorCount && (receipt.Outcome != authority.Applied || receipt.Revision <= 0 || receipt.Revision > held.Revision)) {
			t.Fatalf("incorrect exact pre-fault receipt %d: %+v", i, receipt)
		}
	}
	if !time.Now().Before(timer.At) {
		t.Fatal("the timer deadline elapsed before the primary was stopped")
	}
	select {
	case <-primary.done:
		t.Fatalf("primary exited before the second fault: %v", primary.waitErr)
	default:
	}
	priorSequence := *positionSequence
	failedAt := time.Now()
	primary.stop()
	if primary.waitErr == nil {
		t.Fatal("primary did not exit under a hard process kill")
	}
	var promoted authority.Record
	waitFor(t, ctx, "published same-Cell authority on the prearmed standby", func(probeCtx context.Context) error {
		var err error
		promoted, err = store.GetActive(probeCtx, id)
		if err != nil {
			return err
		}
		if promoted.Authority.Node != spare.Node || promoted.Authority.Epoch != held.Authority.Epoch+1 {
			return fmt.Errorf("waiting for the standby, current authority %+v", promoted.Authority)
		}
		return nil
	})
	owner := promoted.Authority
	if owner.Cell != held.Authority.Cell || owner.Endpoint != spare.Endpoint || owner.Incarnation != spare.Incarnation ||
		promoted.Fencing == "" || promoted.Fencing == held.Fencing || promoted.State.Position != position {
		t.Fatalf("promoted canonical actor has the wrong member, Cell or fence: %+v", owner)
	}
	topology, err := store.Topology(ctx)
	if err != nil || topology.Version <= discovery.Topology.Version || topology.GeometryVersion != discovery.Topology.GeometryVersion ||
		topology.Bounds != discovery.Topology.Bounds || !slices.Equal(topology.Assignments, wantAssignments) {
		t.Fatalf("standby changed more than the owner of its Cell: %+v, %v", topology, err)
	}
	oldActor := mesh.Identity{Node: held.Authority.Node, Incarnation: held.Authority.Incarnation}
	if err := store.CheckMember(ctx, oldActor); !errors.Is(err, authority.ErrNoMember) {
		t.Fatalf("previous member was not expired at promotion: %v", err)
	}
	waitFor(t, ctx, "original HTTPS session accepts fresh standby input", func(probeCtx context.Context) error {
		return input(probeCtx, resume)
	})
	inputAt := time.Now()
	observe(func(update gateway.PositionUpdate) bool {
		return foundation.Vec2(update.Position) == position && update.Version >= view.Version
	})
	viewAt := time.Now()
	cluster.awaitView(cluster.east, authorityRegion(-8), id, -8, "tls-standby-arrival", "applied")
	requireGeometryStaleWriter(t, cluster, spareEndpoint, held, staleID)
	settled := inspect(ids...)
	if settled.Node != owner.Node || settled.Epoch != owner.Epoch || settled.Cell != owner.Cell || settled.Position != position ||
		!slices.Equal(before.Receipts[:priorCount], settled.Receipts[:priorCount]) || settled.Receipts[staleIndex].Found {
		t.Fatalf("standby lost a prior receipt, actor position, or fencing: %+v", settled)
	}
	for i := priorCount; i <= fireIndex; i++ {
		receipt := settled.Receipts[i]
		if receipt.ID != ids[i] || !receipt.Found || receipt.Outcome != authority.Applied || receipt.Owner != owner.Node ||
			receipt.Epoch != owner.Epoch || receipt.Revision <= held.Revision || receipt.Revision > settled.RecordRevision {
			t.Fatalf("fresh input or persistent timer lacks a standby receipt: %+v", receipt)
		}
	}
	if err := input(ctx, hold); err != nil {
		t.Fatalf("replay the pre-fault input through the HTTPS Gateway: %v", err)
	}
	replay := inspect(ids...)
	if replay.RecordRevision != settled.RecordRevision || !slices.Equal(replay.Receipts, settled.Receipts) {
		t.Fatalf("replaying the original input wrote again: %+v / %+v", settled, replay)
	}
	var fired int
	_, err = store.ReplayJournal(ctx, 0, func(entry authority.JournalEntry) error {
		if entry.Entity == id && entry.ID == fireID {
			fired++
			if entry.Owner != owner.Node || entry.Epoch != owner.Epoch || entry.Revision != settled.Receipts[fireIndex].Revision ||
				entry.Outcome != authority.Applied || entry.Effect == nil || entry.Effect.Key != command.Command.Key {
				return errors.New("journal evidence disagrees with the standby timer receipt")
			}
		}
		return nil
	})
	if err != nil || fired != 1 || *positionSequence <= priorSequence {
		t.Fatalf("expected one timer effect and the uninterrupted position sequence: fires=%d, error=%v", fired, err)
	}
	t.Logf("native_tls_standby epoch=%d->%d client_input_ns=%d valid_view_ns=%d view_after_input_ns=%d upper_bound_ns=%d sequence=%d->%d retained_receipts=%d timer_fires=%d stale_receipts=0 replay_writes=0",
		held.Authority.Epoch, owner.Epoch, inputAt.Sub(failedAt).Nanoseconds(), viewAt.Sub(failedAt).Nanoseconds(),
		viewAt.Sub(inputAt).Nanoseconds(), max(inputAt.Sub(failedAt), viewAt.Sub(failedAt)).Nanoseconds(),
		priorSequence, *positionSequence, priorCount, fired)
}
