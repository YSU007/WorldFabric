package distributed_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	v1 "distributed_world_engine/management/v1"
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
		config.TickInterval = time.Second
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
	})
	address := authorityAddresses(t, 1)[0]
	cluster.eastProcess.stop()
	cluster.eastProcess = cluster.startWorkerAtStore("east-recovery-ready", "east", cluster.store, "-management-listen", address, "-management-traces")
	management, err := v1.NewClient("http://"+address, cluster.client)
	if err != nil {
		t.Fatal(err)
	}
	kv, store := failoverStore(t, cluster.config, []string{cluster.store})
	source := cluster.spawn(cluster.west, "leased-source", -8)
	target := cluster.spawn(cluster.east, "target-lease-witness", 12)
	sourceActor := mesh.Identity{Node: source.Node, Incarnation: source.Incarnation}
	targetActor := mesh.Identity{Node: target.Node, Incarnation: target.Incarnation}
	lease := findTestMemberLease(t, cluster.ctx, kv, targetActor)

	move := moveRequest("lease-lost-after-ready", source.Entity, 8)
	initial := failoverRecord(t, cluster.ctx, store, source.Entity)
	deadline := time.Now().UTC().Add(time.Minute)
	timer := mesh.TimerRequest{ID: "retained", At: deadline, Command: haCommand(source.Entity, "unused", "timer", "retained").Command}
	if err := cluster.call(cluster.ctx, cluster.west, "/v2/timer", timer, nil); err != nil {
		t.Fatal(err)
	}
	gate := &readyGate{reached: make(chan struct{}), release: make(chan struct{})}
	defer close(gate.release)
	cluster.eastProxy.holdNextReady.Store(gate)
	sourceFinished := make(chan error, 1)
	go func() {
		_, err := cluster.command(cluster.ctx, cluster.west, move)
		sourceFinished <- err
	}()
	select {
	case <-gate.reached:
	case err := <-sourceFinished:
		t.Fatalf("source finished before a real Ready acknowledgement: %v", err)
	case <-cluster.ctx.Done():
		t.Fatal(cluster.ctx.Err())
	}

	// Ready already reached durable storage. Stop the actual target Worker
	// until the source lease expires while keeping the target lease alive.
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

	ready := failoverRecord(t, cluster.ctx, store, source.Entity)
	if ready.Migration == nil || ready.Migration.Stage != authority.TargetReady || ready.Migration.Key == nil ||
		ready.Migration.Key.ID != authority.ClientOperationPrefix+move.ID {
		t.Fatalf("real Ready response did not confirm the command's durable transition: %+v", ready)
	}
	key := *ready.Migration.Key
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
	select {
	case err := <-sourceFinished:
		if err == nil {
			t.Fatal("the stopped source returned a successful command before expiry")
		}
	case <-cluster.ctx.Done():
		t.Fatal(cluster.ctx.Err())
	}
	query := v1.EventQuery{World: cluster.config.World, Space: cluster.config.Space, Worker: target.Node,
		Entity: source.Entity, CommandID: move.ID, MigrationID: ready.Migration.ID, Type: "authority.handoff.stage"}
	page, err := management.Events(cluster.ctx, query)
	if err != nil {
		t.Fatal(err)
	}
	var stages []string
	var revisions []int64
	for _, event := range page.Events {
		payload, ok := event.Payload.(map[string]any)
		if !ok || event.WorkerID != target.Node || event.EventClass != v1.EventClassLifecycle ||
			event.EventOrigin != v1.NativeRuntimeEvent {
			t.Fatalf("invalid target stage provenance: %+v", event)
		}
		stage, _ := payload["stage"].(string)
		revision, err := strconv.ParseInt(fmt.Sprint(payload["revision"]), 10, 64)
		if stage == "" || err != nil || revision < ready.Revision ||
			(len(revisions) != 0 && revision <= revisions[len(revisions)-1]) {
			t.Fatalf("source sequence did not preserve the durable transitions: %+v", page.Events)
		}
		stages = append(stages, stage)
		revisions = append(revisions, revision)
	}
	if !slices.Equal(stages, []string{"TARGET_READY", "RECOVERING", "COMMITTED"}) {
		t.Fatalf("did not observe the actual target recovery cycle: %v", stages)
	}
	requireAuthority(t, cluster.awaitCommand(cluster.east, move), source.Entity, target.Node, committed.Authority.Epoch)
	receipt, err := management.Receipt(cluster.ctx, query.World, query.Space, source.Entity, move.ID)
	if err != nil || receipt.Epoch != committed.Authority.Epoch || receipt.Revision != revisions[len(revisions)-1] || receipt.Event == nil {
		t.Fatalf("did not recover the command's original receipt: %+v %v", receipt, err)
	}
	requireStudioHandoffCounters(t, cluster, management, string(target.Node), 1, 0)
	t.Logf("actual target stages %v at durable revisions %v and receipt revision %d", stages, revisions, receipt.Revision)
	if os.Getenv("WF_STUDIO_HANDOFF_BROWSER") == "1" {
		runStudioMotionBrowser(cluster, []string{address}, "shows recovery after the actual source lease expires",
			"WF_STUDIO_HANDOFF_MIGRATION="+ready.Migration.ID, "WF_STUDIO_HANDOFF_ENTITY="+strconv.FormatUint(uint64(source.Entity), 10),
			"WF_STUDIO_HANDOFF_EPOCH="+strconv.FormatUint(uint64(committed.Authority.Epoch), 10))
	}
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
