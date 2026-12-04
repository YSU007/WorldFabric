package distributed_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

const testedMemberLease = 3 * time.Second

func configureLeaseFailover(config *mesh.Config) {
	config.MemberLeaseTTL = testedMemberLease
	config.Standby = []mesh.Standby{{Node: "spare-west", Cell: "west"}}
}

func TestAutomaticStandbyPromotesAfterWorkerKill(t *testing.T) {
	cluster := startAuthorityCluster(t, configureLeaseFailover)
	kv, store := failoverStore(t, cluster.config, []string{cluster.store})
	management := authorityAddresses(t, 1)[0]
	spare := cluster.startStandby("spare-west", "-management-listen", management)
	events, err := v1.NewClient("http://"+management, cluster.client)
	if err != nil {
		t.Fatal(err)
	}
	eventQuery := v1.EventQuery{World: cluster.config.World, Space: cluster.config.Space, Worker: "spare-west", Type: "worker.started"}
	waitFor(t, cluster.ctx, "standby Worker native lifecycle startup", func(ctx context.Context) error {
		page, err := events.Events(ctx, eventQuery)
		if err != nil {
			return err
		}
		if len(page.Events) != 1 || page.Events[0].WorkerID != "spare-west" || page.Events[0].EventOrigin != v1.NativeRuntimeEvent {
			return fmt.Errorf("standby startup event %+v", page)
		}
		return nil
	})
	idle, err := events.Topology(cluster.ctx, cluster.config.World, cluster.config.Space)
	if err != nil || idle.AssignmentSource != "durable" || len(idle.Nodes) != 1 || idle.Nodes[0].Role != "standby" ||
		idle.Nodes[0].Ready == nil || !*idle.Nodes[0].Ready {
		t.Fatalf("idle standby topology source: %+v, %v", idle, err)
	}
	entityAuthority := cluster.spawn(cluster.west, "failover", -8)
	actor := mesh.Identity{Node: entityAuthority.Node, Incarnation: entityAuthority.Incarnation}
	originalMember := mesh.Member{Node: actor.Node, Cell: entityAuthority.Cell, Incarnation: actor.Incarnation,
		Endpoint: entityAuthority.Endpoint}
	spawned := cluster.awaitView(cluster.east, authorityRegion(-8), entityAuthority.Entity, -8, "", "")
	checkpoint := haCommand(entityAuthority.Entity, "failover-checkpoint", "checkpoint", "acknowledged")
	requireAuthority(t, cluster.awaitCommand(cluster.east, checkpoint), entityAuthority.Entity, "west", entityAuthority.Epoch)

	// The original worker remains active across more than one configured TTL.
	waitForTime(t, cluster.ctx, time.Now().Add(testedMemberLease+time.Second))
	topology, err := store.Topology(cluster.ctx)
	if err != nil || topology.Version != 1 {
		t.Fatalf("healthy lease changed the topology: %+v error=%v", topology, err)
	}
	expectedAssignments := slices.Clone(topology.Assignments)
	for i := range expectedAssignments {
		if expectedAssignments[i].Node == actor.Node {
			expectedAssignments[i].Node = "spare-west"
		}
	}
	if err := store.CheckMember(cluster.ctx, actor); err != nil {
		t.Fatalf("active member did not renew its lease: %v", err)
	}
	arrival := haCommand(entityAuthority.Entity, "lease-timer", "arrival", "reached")
	timer := mesh.TimerRequest{ID: arrival.ID, At: time.Now().UTC().Add(2 * testedMemberLease), Command: arrival.Command}
	if err := cluster.call(cluster.ctx, cluster.west, "/v2/timer", timer, nil); err != nil {
		t.Fatalf("schedule a timer on the original owner: %v", err)
	}
	before := failoverRecord(t, cluster.ctx, store, entityAuthority.Entity)
	if len(before.Timers) != 1 {
		t.Fatalf("expected the original owner to persist one timer: %+v", before.Timers)
	}

	failedAt := time.Now()
	cluster.westProcess.stop()
	var promoted authority.Record
	waitFor(t, cluster.ctx, "standby owns the original entity and cell", func(ctx context.Context) error {
		// The canonical row may point to the candidate before ownership
		// takes effect at the topology publication.
		record, err := store.GetActive(ctx, entityAuthority.Entity)
		if err != nil {
			return err
		}
		a := record.Authority
		if a.Node != "spare-west" || a.Cell != "west" || a.Epoch != entityAuthority.Epoch+1 || a.Endpoint != spare ||
			a.Entity != entityAuthority.Entity || record.Fencing == before.Fencing {
			return fmt.Errorf("waiting for a fresh standby fence: %+v", a)
		}
		promoted = record
		return nil
	})
	t.Logf("worker kill to observed committed standby authority: %s", time.Since(failedAt))
	if err := store.CheckMember(cluster.ctx, actor); !errors.Is(err, authority.ErrNoMember) {
		t.Fatalf("old incarnation stayed attached at standby commit: %v", err)
	}
	topology, err = store.Topology(cluster.ctx)
	if err != nil || topology.Version != 2 || topology.Bounds != cluster.config.Bounds ||
		!slices.Equal(topology.Assignments, expectedAssignments) {
		t.Fatalf("standby promotion changed geometry or the expected owner: %+v error=%v", topology, err)
	}
	if promoted.State.Position != before.State.Position || promoted.State.ID != before.State.ID {
		t.Fatalf("standby authority lost entity identity or position")
	}
	waitFor(t, cluster.ctx, "durable failover lifecycle events", func(ctx context.Context) error {
		for _, kind := range []string{"worker.membership.lost", "authority.standby.takeover"} {
			eventQuery.Type = kind
			page, err := events.Events(ctx, eventQuery)
			if err != nil {
				return err
			}
			if len(page.Events) != 1 {
				return fmt.Errorf("expected one %s event, got %+v", kind, page)
			}
			event := page.Events[0]
			payload, ok := event.Payload.(map[string]any)
			if !ok || payload["subject"] != "west" || payload["reason"] != "member_absent" ||
				event.CorrelationID == "" || event.CorrelationID != topology.ChangeID || event.TopologyVersion != topology.Version ||
				event.EventOrigin != v1.NativeRuntimeEvent || event.CellID != "west" || event.WorkerID != "spare-west" {
				return fmt.Errorf("native failover event disagrees with durable topology: %+v", event)
			}
		}
		return nil
	})
	t.Log("native membership loss and takeover match the confirmed topology revision")
	active, err := events.Topology(cluster.ctx, cluster.config.World, cluster.config.Space)
	if err != nil || active.TopologyVersion != topology.Version || len(active.Nodes) != 1 ||
		active.Nodes[0].ID != "spare-west" || active.Nodes[0].Role != "worker" || !slices.ContainsFunc(active.Cells, func(cell v1.Cell) bool {
		return cell.Worker == "spare-west" && cell.ID == "west"
	}) {
		t.Fatalf("promoted standby topology source: %+v, %v", active, err)
	}

	// A valid new etcd lease does not let the prior incarnation re-register.
	reused, err := kv.GrantLease(cluster.ctx, int64(testedMemberLease/time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.AttachLeased(cluster.ctx, originalMember, reused.ID); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("expired incarnation registered under a new lease: %v", err)
	}
	if _, err := store.Commit(cluster.ctx, actor, before, authority.Update{State: before.State}); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("expired incarnation wrote with the old fence: %v", err)
	}

	cluster.westProcess = cluster.startWorker("former-primary-restarted", "west")
	rejected := mesh.RoutedCommandV2{
		Authority: before.Authority, Fencing: before.Fencing,
		Request: haCommand(entityAuthority.Entity, "stale-front", "stale", "forbidden"),
	}
	err = mesh.Call(cluster.ctx, cluster.client, cluster.west, "/internal/v2/command", cluster.config.Secret, rejected, nil)
	if !httpStatus(err, http.StatusConflict) {
		t.Fatalf("former primary accepted the original route: %v", err)
	}
	failedSpawn := entity.Spec{Kind: "unauthorized", Position: foundation.Vec2{X: -8}}
	if err := cluster.call(cluster.ctx, cluster.west, "/v1/spawn", failedSpawn, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("former primary created a new Real on an inactive Cell: %v", err)
	}
	requireAuthority(t, cluster.awaitCommand(cluster.east, checkpoint), entityAuthority.Entity, "spare-west", promoted.Authority.Epoch)
	view := cluster.awaitView(cluster.east, authorityRegion(-8), entityAuthority.Entity, -8, "arrival", "reached")
	if view.Version != spawned.Version+2 || string(view.Components["checkpoint"]) != "acknowledged" || view.Components["stale"] != nil {
		t.Fatalf("state, receipt or single timer application changed during failover: %+v", view)
	}
}

func TestAutomaticStandbyFencesTheOriginalPausedProcess(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires POSIX process suspension")
	}
	if _, err := exec.LookPath("kill"); err != nil {
		t.Skip("requires the process signal utility")
	}
	cluster := startAuthorityCluster(t, func(config *mesh.Config) {
		configureLeaseFailover(config)
		config.ScopedWorkIndex = true
	})
	_, store := failoverStore(t, cluster.config, []string{cluster.store})
	cluster.startStandby("spare-west")
	original := cluster.spawn(cluster.west, "pause-failover", -8)
	prior := failoverRecord(t, cluster.ctx, store, original.Entity)
	signal := func(name string) {
		t.Helper()
		pid := strconv.Itoa(cluster.westProcess.command.Process.Pid)
		command := exec.CommandContext(cluster.ctx, "kill", "-"+name, pid)
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("signal the isolated original Worker: %v %s", err, output)
		}
	}
	signal("STOP")
	waitFor(t, cluster.ctx, "paused worker lease expires and ownership moves", func(ctx context.Context) error {
		current, err := store.GetActive(ctx, original.Entity)
		if err != nil {
			return err
		}
		if current.Authority.Node != "spare-west" || current.Authority.Epoch != original.Epoch+1 {
			return fmt.Errorf("ownership is still %+v", current.Authority)
		}
		return nil
	})
	priorActor := mesh.Identity{Node: original.Node, Incarnation: original.Incarnation}
	if _, err := store.Commit(cluster.ctx, priorActor, prior, authority.Update{State: prior.State}); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("paused original retained its obsolete epoch and fence: %v", err)
	}
	signal("CONT")
	awaitWorkerLeaseExit(t, cluster.ctx, cluster.westProcess, filepath.Join(cluster.work, "west.log"))
	cluster.westProcess = cluster.startWorker("paused-former-primary-restarted", "west")
	fenced := mesh.RoutedCommandV2{
		Authority: original, Fencing: prior.Fencing,
		Request: haCommand(original.Entity, "paused-old-writer", "paused", "forbidden"),
	}
	err := mesh.Call(cluster.ctx, cluster.client, cluster.west, "/internal/v2/command", cluster.config.Secret, fenced, nil)
	if !httpStatus(err, http.StatusConflict) {
		t.Fatalf("restarted former primary accepted its obsolete routed command: %v", err)
	}
	view := cluster.awaitView(cluster.east, authorityRegion(-8), original.Entity, -8, "", "")
	if view.Version != prior.State.ViewVersion || view.Components["paused"] != nil {
		t.Fatal("resumed former primary changed authoritative state")
	}
}

func TestAutomaticStandbyRequiresEtcdQuorum(t *testing.T) {
	cluster := startHACluster(t, configureLeaseFailover)
	address := authorityAddresses(t, 1)[0]
	spare := "http://" + address
	standby := startService(t, cluster.work, "same-cell-standby", cluster.world,
		"-mesh", cluster.configPath, "-node", "spare-west", "-listen", address, "-advertise", spare,
		"-directory", cluster.directory, "-store", cluster.endpoints())
	waitHealthy(t, cluster.ctx, "same-cell standby", cluster.client, spare, standby)
	cluster.awaitStatus(spare, "/readyz", http.StatusOK)
	_, store := failoverStore(t, cluster.config, strings.Split(cluster.endpoints(), ","))
	live := cluster.spawn(cluster.west, "no-quorum-failover", -8)
	before := failoverRecord(t, cluster.ctx, store, live.Entity)

	degraded := time.Now()
	cluster.members[0].process.stop()
	cluster.members[1].process.stop()
	cluster.westProcess.stop()
	cluster.awaitStatus(spare, "/readyz", http.StatusServiceUnavailable)
	cluster.awaitStatus(spare, "/healthz", http.StatusOK)
	waitForTime(t, cluster.ctx, degraded.Add(2*testedMemberLease))
	request := haCommand(live.Entity, "minority-cannot-write", "minority", "uncommitted")
	if _, err := cluster.command(cluster.ctx, spare, request); !httpStatus(err, http.StatusServiceUnavailable) {
		t.Fatalf("standby write without quorum: %v", err)
	}

	// Stop the candidate before restoring quorum. Its attempts during the
	// outage must have left the persisted topology and fence unchanged.
	standby.stop()
	t.Logf("standby observed a live process without readiness across %s of lost quorum", time.Since(degraded))
	cluster.startMember(0, "restore-after-minority")
	cluster.startMember(1, "restore-after-minority")
	cluster.awaitQuorum()
	topology, err := store.Topology(cluster.ctx)
	after := failoverRecord(t, cluster.ctx, store, live.Entity)
	if err != nil || topology.Version != 1 || after.Authority != before.Authority || after.Fencing != before.Fencing ||
		after.Revision != before.Revision {
		t.Fatalf("minority committed a topology or authority change: topology=%+v error=%v", topology, err)
	}
}

func failoverStore(t *testing.T, config mesh.Config, endpoints []string) (*authoritykv.Etcd, *authority.Store) {
	t.Helper()
	kv, err := authoritykv.NewEtcd(endpoints, nil)
	if err != nil {
		t.Fatal(err)
	}
	store, err := authority.New(kv, authority.Namespace(config.World, config.Space))
	if err != nil {
		t.Fatal(err)
	}
	return kv, store
}

func failoverRecord(t *testing.T, ctx context.Context, store *authority.Store, id foundation.EntityID) authority.Record {
	t.Helper()
	record, err := store.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	return record
}
