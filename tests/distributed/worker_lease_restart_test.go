package distributed_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestWorkerRestartsAfterConfirmedMembershipLeaseLoss(t *testing.T) {
	cluster := startAuthorityCluster(t, func(config *mesh.Config) {
		config.MemberLeaseTTL = testedMemberLease
		config.ScopedWorkIndex = true
	})
	kv, store := failoverStore(t, cluster.config, []string{cluster.store})
	original := cluster.spawn(cluster.west, "lease-restart", -8)
	actor := mesh.Identity{Node: original.Node, Incarnation: original.Incarnation}
	checkpoint := haCommand(original.Entity, "before-lease-loss", "checkpoint", "acknowledged")
	requireAuthority(t, cluster.awaitCommand(cluster.west, checkpoint), original.Entity, original.Node, original.Epoch)
	before := failoverRecord(t, cluster.ctx, store, original.Entity)
	topology, err := store.TopologyState(cluster.ctx)
	if err != nil {
		t.Fatal(err)
	}
	selected := []authority.ReceiptSelection{{Entity: original.Entity, ID: "command:" + checkpoint.ID}}
	acknowledged, err := store.InspectReceipts(cluster.ctx, selected)
	if err != nil || !acknowledged.Receipts[0].Found || acknowledged.Receipts[0].Epoch != original.Epoch ||
		acknowledged.Receipts[0].Outcome != authority.Applied {
		t.Fatalf("read original command receipt: %+v %v", acknowledged, err)
	}

	// Revoke just the live Worker's lease. Etcd remains available to confirm
	// loss of membership and the process must stop on its own.
	lease := findTestMemberLease(t, cluster.ctx, kv, actor)
	if err := mesh.Call(cluster.ctx, cluster.client, cluster.store, "/v3/lease/revoke", "",
		map[string]string{"ID": strconv.FormatInt(lease, 10)}, nil); err != nil {
		t.Fatalf("revoke original membership lease: %v", err)
	}
	awaitWorkerLeaseExit(t, cluster.ctx, cluster.westProcess, filepath.Join(cluster.work, "west.log"))
	if err := store.CheckMember(cluster.ctx, actor); !errors.Is(err, authority.ErrNoMember) {
		t.Fatalf("original membership survived confirmed lease loss: %v", err)
	}
	if _, err := store.Commit(cluster.ctx, actor, before, authority.Update{State: before.State}); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("expired incarnation retained write authority: %v", err)
	}

	cluster.westProcess = cluster.startWorker("west-after-lease-loss", "west")
	var recovered authority.Record
	waitFor(t, cluster.ctx, "new incarnation recovers the same authority Cell", func(ctx context.Context) error {
		row, err := store.GetActive(ctx, original.Entity)
		if err != nil {
			return err
		}
		if row.Authority.Node != original.Node || row.Authority.Cell != original.Cell ||
			row.Authority.Incarnation == original.Incarnation || row.Authority.Epoch != original.Epoch+1 ||
			row.Fencing == before.Fencing {
			return fmt.Errorf("waiting for a new incarnation and fence in the original Cell: %+v", row.Authority)
		}
		recovered = row
		return nil
	})
	currentTopology, err := store.TopologyState(cluster.ctx)
	if err != nil || currentTopology.Revision != topology.Revision || currentTopology.Topology.Version != topology.Topology.Version {
		t.Fatalf("in-place recovery published a new topology: before=%+v after=%+v error=%v", topology, currentTopology, err)
	}
	if recovered.State.ID != before.State.ID || recovered.State.Position != before.State.Position ||
		recovered.State.Version != before.State.Version || recovered.State.ViewVersion != before.State.ViewVersion {
		t.Fatalf("in-place recovery changed durable entity state: before=%+v after=%+v", before.State, recovered.State)
	}

	replay := cluster.awaitCommand(cluster.west, checkpoint)
	if replay != recovered.Authority {
		t.Fatalf("replay did not route through the new incarnation: %+v", replay)
	}
	afterReplay := failoverRecord(t, cluster.ctx, store, original.Entity)
	receipt, err := store.InspectReceipts(cluster.ctx, selected)
	if err != nil || receipt.ClusterID != acknowledged.ClusterID || receipt.Receipts[0] != acknowledged.Receipts[0] ||
		afterReplay.Revision != recovered.Revision {
		t.Fatalf("replay changed canonical state or original receipt: before=%+v after=%+v error=%v", acknowledged, receipt, err)
	}
	fresh := haCommand(original.Entity, "after-lease-loss", "fresh", "committed")
	if live := cluster.awaitCommand(cluster.west, fresh); live != recovered.Authority {
		t.Fatalf("fresh write did not reach the recovered authority: %+v", live)
	}
	view := cluster.awaitView(cluster.east, authorityRegion(-8), original.Entity, -8, "fresh", "committed")
	if view.Version != before.State.ViewVersion+1 || string(view.Components["checkpoint"]) != "acknowledged" {
		t.Fatalf("expected one fresh mutation and retained checkpoint: %+v", view)
	}
}

func awaitWorkerLeaseExit(t *testing.T, ctx context.Context, process *serviceProcess, logPath string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	select {
	case <-ctx.Done():
		t.Fatalf("Worker did not exit after its lease was invalidated: %v", ctx.Err())
	case <-process.done:
	}
	var exit *exec.ExitError
	if !errors.As(process.waitErr, &exit) || exit.ExitCode() != 1 {
		t.Fatalf("expected a failed Worker exit, got %v", process.waitErr)
	}
	log, err := os.ReadFile(logPath)
	if err != nil || !strings.HasSuffix(strings.TrimSpace(string(log)), authoritykv.ErrLeaseExpired.Error()) {
		t.Fatalf("Worker did not exit with a membership lease error: %s %v", log, err)
	}
}
