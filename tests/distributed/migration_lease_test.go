package distributed_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"runtime"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestReadyHandoffFinishesAfterSourceLeaseExpires(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires POSIX process suspension")
	}
	kill, err := exec.LookPath("kill")
	if err != nil {
		t.Skip("requires the process signal utility")
	}
	cluster := startAuthorityCluster(t, func(config *mesh.Config) {
		config.MemberLeaseTTL = testedMemberLease
		config.ScopedWorkIndex = true
	})
	kv, store := failoverStore(t, cluster.config, []string{cluster.store})
	source := cluster.spawn(cluster.west, "leased-source", -8)
	target := cluster.spawn(cluster.east, "target-lease-witness", 12)
	sourceActor := mesh.Identity{Node: source.Node, Incarnation: source.Incarnation}
	targetActor := mesh.Identity{Node: target.Node, Incarnation: target.Incarnation}
	lease := findTestMemberLease(t, cluster.ctx, kv, targetActor)

	// Suspend the actual target Worker so it cannot commit before expiry.
	// Keep its existing lease alive independently until the process resumes.
	pid := strconv.Itoa(cluster.eastProcess.command.Process.Pid)
	signal := func(name string) error {
		output, err := exec.CommandContext(cluster.ctx, kill, "-"+name, pid).CombinedOutput()
		if err != nil {
			return fmt.Errorf("signal target Worker: %w %s", err, output)
		}
		return nil
	}
	if err := signal("STOP"); err != nil {
		t.Fatal(err)
	}
	stopped := true
	t.Cleanup(func() {
		if stopped {
			_ = signal("CONT")
		}
	})

	move := moveRequest("lease-lost-after-ready", source.Entity, 8)
	initial := failoverRecord(t, cluster.ctx, store, source.Entity)
	deadline := time.Now().UTC().Add(time.Minute)
	timer := authority.Timer{ID: "retained", At: deadline, Command: haCommand(source.Entity, "unused", "timer", "retained").Command}
	frozen, err := store.Commit(cluster.ctx, sourceActor, initial, authority.Update{State: initial.State, Timers: []authority.Timer{timer}})
	if err != nil {
		t.Fatal(err)
	}
	state, err := entity.Restore(frozen.State)
	if err != nil {
		t.Fatal(err)
	}
	if err := state.Apply(move.Command); err != nil {
		t.Fatal(err)
	}
	commandBytes, err := json.Marshal(move.Command)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(commandBytes)
	key := authority.CommandKey{ID: "command:" + move.ID, Digest: hex.EncodeToString(digest[:])}
	request := authority.Migration{ID: move.ID, Target: targetActor, TargetCell: target.Cell,
		GeometryVersion: 1, Destination: state.Snapshot(), Key: &key, Effect: &move.Command}
	if _, err := store.Begin(cluster.ctx, sourceActor, frozen, request); err != nil {
		t.Fatal(err)
	}
	for _, step := range []authority.Stage{authority.Frozen, authority.Transferring} {
		if _, err := store.Advance(cluster.ctx, sourceActor, source.Entity, request.ID, step); err != nil {
			t.Fatal(err)
		}
	}
	ready, err := store.Advance(cluster.ctx, targetActor, source.Entity, request.ID, authority.TargetReady)
	if err != nil || ready.Migration == nil || ready.Migration.Stage != authority.TargetReady {
		t.Fatalf("establish durable Ready: %+v %v", ready.Migration, err)
	}
	failedAt := time.Now()
	cluster.westProcess.stop()
	waitFor(t, cluster.ctx, "source lease expires while target is stopped", func(ctx context.Context) error {
		if err := kv.KeepAlive(ctx, lease); err != nil {
			return err
		}
		if err := store.CheckMember(ctx, sourceActor); !errors.Is(err, authority.ErrNoMember) {
			return fmt.Errorf("source membership not yet absent: %v", err)
		}
		return nil
	})
	expired := failoverRecord(t, cluster.ctx, store, source.Entity)
	if expired.Revision != ready.Revision || expired.Migration == nil || expired.Migration.Stage != authority.TargetReady {
		t.Fatalf("handoff advanced before target resumed: %+v", expired)
	}
	resumedAt := time.Now()
	if err := signal("CONT"); err != nil {
		t.Fatal(err)
	}
	stopped = false
	cluster.awaitView(cluster.east, authorityRegion(8), source.Entity, 8, "", "")
	visibleAt := time.Now()
	t.Logf("source failure to visible target %s, resumed target to visible %s",
		visibleAt.Sub(failedAt), visibleAt.Sub(resumedAt))
	committed := failoverRecord(t, cluster.ctx, store, source.Entity)
	requireAuthority(t, committed.Authority, source.Entity, target.Node, source.Epoch+1)
	if committed.Fencing == initial.Fencing || len(committed.Timers) != 1 ||
		committed.Timers[0].ID != timer.ID || !committed.Timers[0].At.Equal(deadline) {
		t.Fatalf("handoff did not preserve timer and advance fence: %+v", committed)
	}
	if _, err := store.Commit(cluster.ctx, sourceActor, initial, authority.Update{State: initial.State}); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("source retained its former fence: %v", err)
	}
	requireAuthority(t, cluster.awaitCommand(cluster.east, move), source.Entity, target.Node, committed.Authority.Epoch)
	receipts := 0
	if _, err := store.ReplayJournal(cluster.ctx, 0, func(entry authority.JournalEntry) error {
		if entry.ID == key.ID && entry.Entity == source.Entity && entry.Epoch == committed.Authority.Epoch {
			receipts++
		}
		return nil
	}); err != nil || receipts != 1 {
		t.Fatalf("handoff receipt count %d: %v", receipts, err)
	}
}

func findTestMemberLease(t *testing.T, ctx context.Context, kv *authoritykv.Etcd, actor mesh.Identity) int64 {
	t.Helper()
	values, err := kv.List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range values {
		var member mesh.Member
		if value.LeaseID != 0 && json.Unmarshal(value.Data, &member) == nil &&
			member.Node == actor.Node && member.Incarnation == actor.Incarnation {
			return value.LeaseID
		}
	}
	t.Fatal("target Worker has no lease")
	return 0
}

func TestBlockedHandoffAllowsUnrelatedCommand(t *testing.T) {
	cluster := startAuthorityCluster(t)
	first := cluster.spawn(cluster.west, "blocked", -8)
	second := cluster.spawn(cluster.west, "independent", -12)
	move := moveRequest("blocked-handoff", first.Entity, 8)
	gate := &readyGate{reached: make(chan struct{}), release: make(chan struct{})}
	cluster.eastProxy.holdNextReady.Store(gate)
	result := make(chan error, 1)
	go func() {
		_, err := cluster.command(cluster.ctx, cluster.west, move)
		result <- err
	}()
	select {
	case <-gate.reached:
	case err := <-result:
		close(gate.release)
		t.Fatalf("move finished before the readiness gate: %v", err)
	case <-time.After(8 * time.Second):
		close(gate.release)
		t.Fatal("move never reached the readiness gate")
	}
	ctx, cancel := context.WithTimeout(cluster.ctx, 750*time.Millisecond)
	started := time.Now()
	other, err := cluster.command(ctx, cluster.west, haCommand(second.Entity, "independent-write", "status", "advanced"))
	cancel()
	close(gate.release)
	if err != nil {
		t.Fatalf("unrelated command waited on the paused handoff: %v", err)
	}
	requireAuthority(t, other, second.Entity, second.Node, second.Epoch)
	t.Logf("independent authoritative command while Ready ACK held %s", time.Since(started))
	if err := <-result; err != nil {
		t.Fatalf("handoff failed after releasing the readiness gate: %v", err)
	}
}
