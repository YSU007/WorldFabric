package distributed_test

import (
	"context"
	"fmt"
	"net/http"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/gateway"
	"distributed_world_engine/protocol/mesh"
)

func TestGatewayRecoversSessionAfterPrimaryKill(t *testing.T) {
	ha := startHACluster(t, configureLeaseFailover)
	ha.store = ha.endpoints()
	spare := ha.startStandby("spare-west")
	store := ha.authorityStore()

	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	binary := filepath.Join(ha.work, "gatewayd")
	build := exec.CommandContext(ha.ctx, "go", "build", "-o", binary, "./cmd/gatewayd")
	build.Dir = root
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build gateway: %v\n%s", err, out)
	}
	address := authorityAddresses(t, 1)[0]
	endpoint := "http://" + address
	const credential = "gateway-recovery-test-join"
	process := startService(t, ha.work, "gateway", binary, "-listen", address, "-mesh", ha.configPath,
		"-worlds", ha.west+","+ha.east, "-join-token", credential, "-npc=false")
	waitHealthy(t, ha.ctx, "gateway", ha.client, endpoint, process)

	// Only the primary and east ingress are configured on the Gateway. The
	// existing token must work through east when the assigned owner is the spare.
	var session gateway.JoinResponse
	join := profile.JoinRequest{Name: "recovery-player", Position: foundation.Vec2{X: -8}}
	if err := mesh.Call(ha.ctx, ha.client, endpoint, "/v1/join", credential, join, &session); err != nil {
		t.Fatal(err)
	}
	if session.Token == "" || session.Entity == 0 {
		t.Fatal("join did not return a session")
	}
	input := func(ctx context.Context, request profile.InputRequest) error {
		return mesh.Call(ctx, ha.client, endpoint, "/v1/input", session.Token, request, nil)
	}
	walk := profile.InputRequest{ID: "walk-before-fault", Velocity: foundation.Vec2{X: 1}}
	hold := profile.InputRequest{ID: "hold-before-fault"}
	for _, request := range []profile.InputRequest{walk, hold} {
		if err := input(ha.ctx, request); err != nil {
			t.Fatal(err)
		}
	}
	before := failoverRecord(t, ha.ctx, store, session.Entity)
	requireAuthority(t, before.Authority, session.Entity, "west", 1)
	if before.Fencing == "" || before.State.Velocity != (foundation.Vec2{}) {
		t.Fatal("fixture did not stop on an active, fenced primary")
	}
	initialReceipts := gatewayInputReceipts(t, ha.ctx, store, session.Entity)
	if len(initialReceipts) != 2 {
		t.Fatalf("found %d acknowledged inputs before failure, want 2", len(initialReceipts))
	}
	initialReceiptsByVelocity := make(map[foundation.Vec2]bool, len(initialReceipts))
	for _, receipt := range initialReceipts {
		if receipt.Owner != before.Authority.Node || receipt.Epoch != before.Authority.Epoch {
			t.Fatalf("input was not confirmed by the primary: %+v", receipt)
		}
		initialReceiptsByVelocity[receipt.Effect.Vector] = true
	}
	if !initialReceiptsByVelocity[walk.Velocity] || !initialReceiptsByVelocity[hold.Velocity] {
		t.Fatal("missing confirmed walk or hold")
	}

	var ack, positionSequence uint64
	var lastView time.Time
	observe := func(ctx context.Context) error {
		var snapshot gateway.ObserveResponse
		if err := mesh.Call(ctx, ha.client, endpoint, "/v1/observe", session.Token, gateway.ObserveRequest{Ack: ack}, &snapshot); err != nil {
			if !httpStatus(err, http.StatusServiceUnavailable) {
				t.Fatalf("unexpected observe error on the existing token: %v", err)
			}
			return err
		}
		at := time.Now()
		if snapshot.PositionSequence <= positionSequence {
			t.Fatalf("client position sequence reset from %d to %d", positionSequence, snapshot.PositionSequence)
		}
		positionSequence = snapshot.PositionSequence
		if snapshot.Reliable != nil {
			if ack != 0 && snapshot.Reliable.Reset {
				t.Fatal("existing session received a new reliable baseline")
			}
			ack = snapshot.Reliable.Sequence
		}
		for _, update := range snapshot.Positions {
			if update.Entity != session.Entity {
				continue
			}
			if update.Version < before.State.ViewVersion {
				return fmt.Errorf("player projection version %d is behind version %d", update.Version, before.State.ViewVersion)
			}
			if update.Version != before.State.ViewVersion || foundation.Vec2(update.Position) != before.State.Position {
				t.Fatalf("player projection changed across the primary kill: %+v", update)
			}
			lastView = at
			return nil
		}
		return fmt.Errorf("gateway frame did not contain the bound entity")
	}
	waitFor(t, ha.ctx, "acknowledged player position on the primary", observe)
	if ack == 0 {
		t.Fatal("fixture did not establish a reliable session baseline")
	}
	beforeSequence, lastHealthyView := positionSequence, lastView
	failedAt := time.Now()
	ha.westProcess.stop()

	var resumedInput, resumedView time.Time
	var unavailableInputs, incompleteViews int
	resume := profile.InputRequest{ID: "first-input-after-fault"}
	waitFor(t, ha.ctx, "same token resumes input and position observations", func(ctx context.Context) error {
		if resumedView.IsZero() {
			if err := observe(ctx); err != nil {
				incompleteViews++
			} else {
				resumedView = lastView
			}
		}
		if resumedInput.IsZero() {
			if err := input(ctx, resume); err != nil {
				if !httpStatus(err, http.StatusServiceUnavailable) {
					t.Fatalf("unexpected input error on the existing token: %v", err)
				}
				unavailableInputs++
			} else {
				resumedInput = time.Now()
			}
		}
		if resumedInput.IsZero() || resumedView.IsZero() {
			return fmt.Errorf("unavailable inputs=%d, incomplete views=%d", unavailableInputs, incompleteViews)
		}
		return nil
	})
	if unavailableInputs == 0 || positionSequence <= beforeSequence {
		t.Fatalf("did not observe interrupted input and continuing position sequence: %d, %d -> %d",
			unavailableInputs, beforeSequence, positionSequence)
	}

	after := failoverRecord(t, ha.ctx, store, session.Entity)
	requireAuthority(t, after.Authority, session.Entity, "spare-west", before.Authority.Epoch+1)
	if after.Authority.Endpoint != spare || after.Fencing == "" || after.Fencing == before.Fencing ||
		!reflect.DeepEqual(after.State, before.State) {
		t.Fatalf("standby did not preserve state and replace authority fencing: %+v", after.Authority)
	}
	receipts := gatewayInputReceipts(t, ha.ctx, store, session.Entity)
	retained := 0
	for id, entry := range initialReceipts {
		if !reflect.DeepEqual(receipts[id], entry) {
			t.Fatalf("confirmed primary receipt %s was lost or changed", id)
		}
		retained++
	}
	if len(receipts) != len(initialReceipts)+1 {
		t.Fatalf("expected one new receipt after recovery, got %d total", len(receipts))
	}
	for id, entry := range receipts {
		if _, exists := initialReceipts[id]; !exists &&
			(entry.Owner != after.Authority.Node || entry.Epoch != after.Authority.Epoch || entry.Effect.Vector != resume.Velocity) {
			t.Fatalf("recovery input was not confirmed by the standby: %+v", entry)
		}
	}

	if err := input(ha.ctx, walk); err != nil {
		t.Fatalf("replaying the original client input after failover: %v", err)
	}
	replayed := failoverRecord(t, ha.ctx, store, session.Entity)
	if replayed.Revision != after.Revision || !reflect.DeepEqual(gatewayInputReceipts(t, ha.ctx, store, session.Entity), receipts) {
		t.Fatal("replayed input committed a second authoritative change")
	}

	t.Logf("gateway_recovery input_ns=%d view_ns=%d view_gap_ns=%d unavailable_inputs=%d incomplete_views=%d acknowledged_before=%d retained=%d replay_writes=0",
		resumedInput.Sub(failedAt).Nanoseconds(), resumedView.Sub(failedAt).Nanoseconds(), resumedView.Sub(lastHealthyView).Nanoseconds(),
		unavailableInputs, incompleteViews, len(initialReceipts), retained)
}

func gatewayInputReceipts(t *testing.T, ctx context.Context, store *authority.Store, player foundation.EntityID) map[string]authority.JournalEntry {
	t.Helper()
	receipts := make(map[string]authority.JournalEntry)
	_, err := store.ReplayJournal(ctx, 0, func(entry authority.JournalEntry) error {
		if entry.Entity != player || entry.Effect == nil || entry.Effect.Kind != entity.SetVelocity {
			return nil
		}
		if _, duplicate := receipts[entry.ID]; duplicate || entry.Outcome != authority.Applied {
			return fmt.Errorf("invalid player input receipt: %s", entry.ID)
		}
		receipts[entry.ID] = entry
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return receipts
}
