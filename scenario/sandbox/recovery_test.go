package sandbox

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario"
)

func TestManagedWorkerCrashAndRecoveryUsesIsolatedProcesses(t *testing.T) {
	dir := os.Getenv("WF_STUDIO_CHAOS_BINARIES")
	if dir == "" || testing.Short() {
		t.Skip("run make studio-chaos-test to provide the real isolated binaries")
	}
	binaries, err := OpenBinaries(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", t.TempDir())
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	report := binaries.RunWorkerRecovery(ctx, nil)
	if !report.Passed {
		for _, step := range report.Steps {
			if !step.Passed {
				t.Logf("%s: %s", step.ID, step.Details)
			}
		}
		t.Fatal("managed Worker recovery assertions failed")
	}
	if report.AfterEpoch != report.BeforeEpoch+1 || report.StoppedAt == nil || report.DetectedAt == nil ||
		report.RecoveredAt == nil || report.DetectedAt.Before(*report.StoppedAt) || report.RecoveredAt.Before(*report.DetectedAt) {
		t.Fatalf("missing actual recovery timing or epoch: %+v", report)
	}
	if report.Evidence == nil || len(report.Evidence.Events) != 4 || report.Survivor == nil || report.Recovered == nil ||
		report.Survivor.ID != "east" || report.Recovered.ID != "west" {
		t.Fatalf("missing evidence from both real Workers: %+v", report)
	}
	observation := report.ManagementRecovery
	if observation == nil || observation.Entity != report.Evidence.EntityID || !observation.WatchInterrupted ||
		!observation.SnapshotUnavailable || observation.PreviousInstance == observation.CurrentInstance ||
		observation.PreviousGeneration == observation.CurrentGeneration ||
		!slices.Contains(observation.Gap, "generation_changed") || observation.SnapshotAt == nil {
		t.Fatalf("missing real Management stream interruption and authoritative baseline: %+v", observation)
	}
	topology := checkTopologyPhases(t, report, "worker-state")
	before := findPhaseNode(t, topology[0], "west")
	outage := findPhaseNode(t, topology[1], "west")
	after := findPhaseNode(t, topology[2], "west")
	if before.Connection != "connected" || outage.Connection != "stopped" || after.Ready == nil || !*after.Ready ||
		before.InstanceID == "" || after.InstanceID == "" || before.InstanceID == after.InstanceID {
		t.Fatalf("missing observed Worker downtime and new incarnation: %+v", topology)
	}
	checkManagedProcessPairs(t, report, 5)
	cancelCtx, stop := context.WithCancel(ctx)
	defer stop()
	interrupted := binaries.RunWorkerRecovery(cancelCtx, func(step scenario.StepResult) {
		if step.ID == "checkpoint" {
			stop()
		}
	})
	if interrupted.Passed || interrupted.StopReason != "cancelled" || interrupted.InstanceID == "" || interrupted.StoppedAt != nil ||
		interrupted.Steps[len(interrupted.Steps)-1].ID != "cleanup" || !interrupted.Steps[len(interrupted.Steps)-1].Passed {
		t.Fatalf("cancelled experiment advanced or missed cleanup: %+v", interrupted)
	}
	checkManagedProcessPairs(t, interrupted, 4)
	deadline, finish := context.WithTimeout(ctx, 6*time.Second)
	defer finish()
	var live ProcessHistory
	expired := binaries.WithProcessHistory(&live).RunWorkerRecovery(deadline, func(step scenario.StepResult) {
		if step.ID == "checkpoint" && step.Passed {
			events, dropped := live.Snapshot()
			if len(events) != 4 || dropped != 0 || !slices.ContainsFunc(events, func(event ProcessEvent) bool {
				return event.Role == "west" && event.State == "started"
			}) {
				t.Errorf("owned live processes unavailable while the experiment is active: %+v", events)
			}
			<-deadline.Done()
		}
	})
	if expired.Passed || expired.StopReason != "deadline_exceeded" || expired.StoppedAt != nil ||
		expired.Steps[len(expired.Steps)-1].ID != "cleanup" || !expired.Steps[len(expired.Steps)-1].Passed {
		t.Fatalf("deadline did not stop and clean up the real experiment: %+v", expired)
	}
	checkManagedProcessPairs(t, expired, 4)
	if entries, err := os.ReadDir(os.Getenv("TMPDIR")); err != nil || len(entries) != 0 {
		t.Fatalf("recovery left a data directory: %+v %v", entries, err)
	}
}

func checkManagedProcessPairs(t *testing.T, report RecoveryReport, count int) {
	t.Helper()
	started := make(map[int]ProcessEvent)
	exited := make(map[int]bool)
	for _, event := range report.ProcessEvents {
		if event.Ordinal <= 0 || event.Role == "" || event.At.IsZero() {
			t.Fatalf("invalid process event: %+v", event)
		}
		switch event.State {
		case "started":
			if _, found := started[event.Ordinal]; found || event.ExitCode != nil {
				t.Fatalf("repeated or invalid start event: %+v", event)
			}
			started[event.Ordinal] = event
		case "exited":
			first, found := started[event.Ordinal]
			if !found || exited[event.Ordinal] || first.Role != event.Role || event.At.Before(first.At) || event.ExitCode == nil {
				t.Fatalf("invalid real child exit: %+v", event)
			}
			exited[event.Ordinal] = true
		default:
			t.Fatalf("unknown process event: %+v", event)
		}
	}
	if len(started) != count || len(exited) != count || report.ProcessEventsDropped != 0 {
		t.Fatalf("expected %d owned starts and reaped exits: %+v", count, report.ProcessEvents)
	}
}

func TestSandboxRejectsMissingOrLinkedBinaries(t *testing.T) {
	dir := t.TempDir()
	if err := os.Symlink("/bin/sh", filepath.Join(dir, etcd)); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenBinaries(dir); err == nil {
		t.Fatal("accepted arbitrary symlink as managed binary")
	}
	report := (Binaries{}).RunWorkerRecovery(context.Background(), nil)
	if report.Status != scenario.Blocked || report.InstanceID != "" {
		t.Fatalf("unconfigured Sandbox attempted a run: %+v", report)
	}
}

func TestManagedStandbyTakesAuthorityAndFormerPrimaryIsFenced(t *testing.T) {
	dir := os.Getenv("WF_STUDIO_CHAOS_BINARIES")
	if dir == "" || testing.Short() {
		t.Skip("run make studio-chaos-test to provide the real isolated binaries")
	}
	binaries, err := OpenBinaries(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", t.TempDir())
	ctx, cancel := context.WithTimeout(context.Background(), 42*time.Second)
	defer cancel()
	report := binaries.Run(ctx, StandbyTakeover, nil)
	if !report.Passed {
		for _, step := range report.Steps {
			if !step.Passed {
				t.Logf("%s: %s", step.ID, step.Details)
			}
		}
		t.Fatal("standby takeover or fencing assertion failed")
	}
	if report.Standby == nil || report.Standby.Role != "standby" || report.Recovered == nil ||
		report.Recovered.ID != report.Standby.ID || report.Recovered.Role != "worker" ||
		report.TopologyVersion == 0 || report.AfterEpoch != report.BeforeEpoch+1 ||
		report.Evidence == nil || len(report.Evidence.Events) != 5 {
		t.Fatalf("missing real standby role change and evidence: %+v", report)
	}
	topology := checkTopologyPhases(t, report, "standby-authority")
	if findPhaseNode(t, topology[0], "spare-west").Role != "standby" || findPhaseNode(t, topology[2], "spare-west").Role != "worker" ||
		topology[2].TopologyVersion != report.TopologyVersion || !slices.ContainsFunc(topology[2].Cells, func(cell v1.Cell) bool {
		return cell.ID == "west" && cell.Worker == "spare-west"
	}) {
		t.Fatalf("missing observed promotion and cell reassignment: %+v", topology)
	}
	if entries, err := os.ReadDir(os.Getenv("TMPDIR")); err != nil || len(entries) != 0 {
		t.Fatalf("takeover left a data directory: %+v %v", entries, err)
	}
}

func TestManagedStorageOutageRejectsAndThenCommitsTheSameWrite(t *testing.T) {
	dir := os.Getenv("WF_STUDIO_CHAOS_BINARIES")
	if dir == "" || testing.Short() {
		t.Skip("run make studio-chaos-test to provide the real isolated binaries")
	}
	binaries, err := OpenBinaries(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", t.TempDir())
	ctx, cancel := context.WithTimeout(context.Background(), 42*time.Second)
	defer cancel()
	report := binaries.Run(ctx, StorageRecovery, nil)
	if !report.Passed {
		for _, step := range report.Steps {
			if !step.Passed {
				t.Logf("%s: %s", step.ID, step.Details)
			}
		}
		t.Fatal("storage outage or recovery assertion failed")
	}
	if report.StorageBefore == nil || report.StorageDuring == nil || report.StorageAfter == nil ||
		!report.StorageDuring.Partial || report.StorageBefore.Endpoints[0].MemberID != report.StorageAfter.Endpoints[0].MemberID ||
		report.OutageNS <= report.DetectionNS || report.AfterEpoch != report.BeforeEpoch || report.Evidence == nil ||
		len(report.Evidence.Events) != 1 || report.FailureTrace == nil || !slices.Contains(report.ObservedGaps, "capture_incomplete") {
		t.Fatalf("storage status, continuity or event proof missing: %+v", report)
	}
	topology := checkTopologyPhases(t, report, "durable-write")
	if findPhaseNode(t, topology[0], "storage").Connection != "responding" ||
		findPhaseNode(t, topology[1], "storage").Connection != "stopped" ||
		findPhaseNode(t, topology[2], "storage").Connection != "responding" {
		t.Fatalf("missing observed storage outage and return: %+v", topology)
	}
	if entries, err := os.ReadDir(os.Getenv("TMPDIR")); err != nil || len(entries) != 0 {
		t.Fatalf("storage experiment left a data directory: %+v %v", entries, err)
	}
}

func checkTopologyPhases(t *testing.T, report RecoveryReport, scope string) []TopologySample {
	t.Helper()
	if report.OutageScope != scope || report.RecoveryNS+report.DetectionNS != report.OutageNS ||
		report.RecoveryNS == 0 || len(report.Topology) != 3 {
		t.Fatalf("missing component-specific outage interval or topology: %+v", report)
	}
	phases := []string{"baseline", "fault", "recovery"}
	for i, sample := range report.Topology {
		if sample.Phase != phases[i] || sample.SampledAt.IsZero() || len(sample.ConfiguredLinks) < 4 ||
			findPhaseNode(t, sample, "directory").Connection != "responding" {
			t.Fatalf("missing real observations for %s: %+v", phases[i], sample)
		}
		if i > 0 && sample.SampledAt.Before(report.Topology[i-1].SampledAt) {
			t.Fatalf("topology samples are out of order: %+v", report.Topology)
		}
	}
	return report.Topology
}

func findPhaseNode(t *testing.T, sample TopologySample, id foundation.NodeID) v1.TopologyNode {
	t.Helper()
	i := slices.IndexFunc(sample.Nodes, func(node v1.TopologyNode) bool { return node.ID == id })
	if i < 0 {
		t.Fatalf("topology sample did not include %s: %+v", id, sample)
	}
	return sample.Nodes[i]
}

func TestSandboxReservesItsPortsUntilLaunchAndReleasesOnCleanup(t *testing.T) {
	cluster, err := newCluster(context.Background(), Binaries{}, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cluster.close() })
	for _, address := range []string{cluster.storageAddr, cluster.peerAddr, cluster.directoryAddr,
		cluster.west.gameAddr, cluster.west.managementAddr, cluster.east.gameAddr, cluster.east.managementAddr,
		cluster.spare.gameAddr, cluster.spare.managementAddr} {
		if cluster.reserved[address] == nil {
			t.Fatalf("sandbox left %s available before launch", address)
		}
		if listener, err := net.Listen("tcp4", address); err == nil {
			_ = listener.Close()
			t.Fatalf("another process could bind the reserved address %s", address)
		}
	}
	cluster.releaseAddresses(cluster.west.gameAddr)
	assertBindable := func(address string) {
		t.Helper()
		listener, err := net.Listen("tcp4", address)
		if err != nil {
			t.Fatalf("released address %s remained occupied: %v", address, err)
		}
		_ = listener.Close()
	}
	assertBindable(cluster.west.gameAddr)
	if err := cluster.close(); err != nil {
		t.Fatal(err)
	}
	assertBindable(cluster.spare.gameAddr)
}
