package distributed_test

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/simulation"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestWfctlReadsActualWorkerTopologyCommandReceiptAndTrace(t *testing.T) {
	cluster := startAuthorityCluster(t, func(config *mesh.Config) { config.SpatialTileDepth = 4 })
	management := authorityAddresses(t, 5)
	cluster.dirProcess.stop()
	cluster.dirProcess = cluster.startCoordinator("coordinator-wfctl", "-management-listen", management[4])
	cluster.westProcess.stop()
	cluster.eastProcess.stop()
	cluster.westProcess = cluster.startWorkerAtStore("west-wfctl", "west", cluster.store,
		"-management-listen", management[0], "-management-traces")
	cluster.eastProcess = cluster.startWorkerAtStore("east-wfctl", "east", cluster.store,
		"-management-listen", management[1], "-management-traces")

	const gatewayID = "gateway-wfctl"
	gateway := startService(t, cluster.work, gatewayID, buildGateway(t, cluster), "-listen", management[2],
		"-mesh", cluster.configPath, "-worlds", cluster.west+","+cluster.east, "-join-token", "wfctl-gateway-fixture",
		"-management-listen", management[3], "-management-id", gatewayID)
	waitHealthy(t, cluster.ctx, gatewayID, cluster.client, "http://"+management[2], gateway)
	binary := filepath.Join(cluster.work, "wfctl")
	build := exec.CommandContext(cluster.ctx, "go", "build", "-o", binary, "./cmd/wfctl")
	build.Dir = "../.."
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build wfctl: %v %s", err, output)
	}
	command := func(endpoint string, args ...string) []byte {
		t.Helper()
		process := exec.CommandContext(cluster.ctx, binary, append(args, "-runtime", "http://"+endpoint)...)
		output, err := process.Output()
		if err != nil {
			t.Fatalf("wfctl %v: %v", args, err)
		}
		return output
	}
	var topology v1.TopologyReport
	if err := json.Unmarshal(command(management[0], "workers", "list"), &topology); err != nil ||
		len(topology.Nodes) != 1 || topology.Nodes[0].ID != "west" || topology.AssignmentSource != "durable" {
		t.Fatalf("wfctl topology did not return the actual Worker and durable assignment: %+v %v", topology, err)
	}

	for _, fixture := range []struct {
		endpoint, role, node string
		hasStorage           bool
	}{
		{management[0], "worker", "west", true},
		{management[1], "worker", "east", true},
		{management[3], "gateway", gatewayID, false},
		{management[4], "coordinator", "", false},
	} {
		var report struct {
			SchemaVersion string `json:"schemaVersion"`
			InstanceID    string `json:"instanceId"`
			Mode          string `json:"mode"`
			CollectedAt   time.Time
			Metrics       struct {
				Samples []v1.Metric
			}
			Topology struct {
				Status   string
				Snapshot *v1.TopologyReport
			}
			Storage struct {
				Status   string
				Snapshot *v1.StorageReport
			}
		}
		if err := json.Unmarshal(command(fixture.endpoint, "diagnostics", "report"), &report); err != nil ||
			report.SchemaVersion != v1.Version || report.InstanceID == "" || report.CollectedAt.IsZero() ||
			len(report.Metrics.Samples) == 0 || report.Topology.Snapshot == nil {
			t.Fatalf("invalid %s report: schema=%q, samples=%d, topology=%q, storage=%q: %v",
				fixture.role, report.SchemaVersion, len(report.Metrics.Samples), report.Topology.Status, report.Storage.Status, err)
		}
		node := report.Topology.Snapshot.Nodes[0]
		if node.Role != fixture.role || fixture.node != "" && string(node.ID) != fixture.node || node.InstanceID != report.InstanceID {
			t.Fatalf("wrong report source for %s: %+v", fixture.role, node)
		}
		for _, metric := range report.Metrics.Samples {
			if metric.InstanceID != report.InstanceID || metric.SampledAt.IsZero() {
				t.Fatalf("unverifiable source metric in diagnostic report: %+v", metric)
			}
		}
		if fixture.hasStorage {
			if report.Storage.Snapshot == nil || report.Storage.Snapshot.InstanceID != report.InstanceID ||
				report.Storage.Snapshot.Membership == nil {
				t.Fatalf("Worker report omitted actual etcd membership: %+v", report.Storage)
			}
		} else if report.Storage.Status != "unsupported" || report.Storage.Snapshot != nil {
			t.Fatalf("%s report invented a storage view: %+v", fixture.role, report.Storage)
		}
		t.Logf("wfctl verified %s %s with %d actual metrics and storage %s", fixture.role, node.ID, len(report.Metrics.Samples), report.Storage.Status)
	}

	subject := cluster.spawn(cluster.west, "wfctl-mesh-subject", -8)
	move := moveRequest("wfctl-real-command", subject.Entity, 8)
	current := cluster.awaitCommand(cluster.west, move)
	requireAuthority(t, current, subject.Entity, "east", subject.Epoch+1)

	wireID := strconv.FormatUint(uint64(subject.Entity), 10)
	var eastCaps v1.Capabilities
	if err := json.Unmarshal(command(management[1], "capabilities"), &eastCaps); err != nil || eastCaps.InstanceID == "" {
		t.Fatalf("wfctl did not identify the real East instance: %+v %v", eastCaps, err)
	}
	var detail v1.Detail
	if err := json.Unmarshal(command(management[1], "entities", "inspect", "-entity", wireID, "-instance", eastCaps.InstanceID), &detail); err != nil ||
		detail.ID != subject.Entity || detail.AuthorityWorker != "east" || detail.Epoch != current.Epoch {
		t.Fatalf("wfctl entity inspection did not match canonical state: %+v %v", detail, err)
	}
	switched := exec.CommandContext(cluster.ctx, binary, "entities", "inspect", "-entity", wireID,
		"-runtime", "http://"+management[0], "-instance", eastCaps.InstanceID)
	if output, err := switched.Output(); err == nil || len(output) != 0 {
		t.Fatalf("wfctl followed a different Runtime despite an explicit instance: %s %v", output, err)
	}
	var tiles v1.SpatialTilePage
	if err := json.Unmarshal(command(management[1], "worlds", "tiles", "-worker", "east", "-level", "2", "-tiles-wide", "4", "-tiles-high", "4"), &tiles); err != nil ||
		tiles.InstanceID != eastCaps.InstanceID || tiles.LogicalCount != 0 || tiles.ProjectedCount == 0 ||
		tiles.Consistency != v1.TileConsistencyPublication || len(tiles.Sources) != 1 || tiles.Sources[0].WorkerID != "east" || len(tiles.Tiles) != 16 {
		t.Fatalf("wfctl did not return a measured Worker projection: %+v %v", tiles, err)
	}
	var firstTile, nextTile v1.SpatialTileFrame
	observed := command(management[1], "worlds", "observe", "-worker", "east", "-level", "2",
		"-tiles-wide", "4", "-tiles-high", "4", "-frames", "2", "-timeout", "5s")
	frames := json.NewDecoder(bytes.NewReader(observed))
	firstErr, nextErr := frames.Decode(&firstTile), frames.Decode(&nextTile)
	if firstErr != nil || nextErr != nil || !errors.Is(frames.Decode(new(v1.SpatialTileFrame)), io.EOF) || firstTile.Type != "snapshot" || firstTile.Sequence != 1 ||
		firstTile.Page.InstanceID != eastCaps.InstanceID || firstTile.Page.ProjectedCount == 0 || len(firstTile.Page.Tiles) != 16 ||
		nextTile.Type != "delta" || nextTile.Sequence != 2 || nextTile.Base != 1 || nextTile.StreamID != firstTile.StreamID {
		t.Fatalf("wfctl did not stream a pinned Worker snapshot and delta: %s (%v, %v)", observed, firstErr, nextErr)
	}
	t.Logf("wfctl read a complete Worker publication followed by a delta at sequence %d", nextTile.Sequence)
	var receipt v1.Receipt
	if err := json.Unmarshal(command(management[1], "entities", "receipt", "-entity", wireID, "-command", move.ID), &receipt); err != nil ||
		!receipt.Found || receipt.ID != move.ID || receipt.Revision == 0 || receipt.Epoch != current.Epoch ||
		receipt.Event == nil || receipt.Event.EventClass != v1.EventClassBusiness || receipt.Event.InstanceID != eastCaps.InstanceID {
		t.Fatalf("wfctl did not return the confirmed command receipt: %+v %v", receipt, err)
	}
	output := command(management[0], "events", "watch", "-command", move.ID, "-type", "authority.handoff.stage", "-cell", "east", "-pages", "1")
	first := bufio.NewScanner(bytes.NewReader(output))
	if !first.Scan() {
		t.Fatal("wfctl did not report a native event page")
	}
	var events v1.EventPage
	if err := json.Unmarshal(first.Bytes(), &events); err != nil || len(events.Events) == 0 || len(events.Gap) != 0 {
		t.Fatalf("invalid native NDJSON: %+v %v", events, err)
	}
	if events.Events[0].CellID != "west" || !slices.Contains(events.Events[0].RelatedCells, "east") {
		t.Fatalf("target Cell filter lost the source-owned preparation: %+v", events.Events)
	}
	var traceID string
	for _, event := range events.Events {
		if event.TraceID != "" && event.EventOrigin == v1.NativeRuntimeEvent && event.EntityID == subject.Entity {
			traceID = event.TraceID
			break
		}
	}
	if traceID == "" {
		t.Fatal("native migration events did not contain a trace reference")
	}
	var trace v1.TraceReport
	if err := json.Unmarshal(command(management[0], "traces", "inspect", "-trace", traceID), &trace); err != nil ||
		trace.TraceID != traceID || !slices.ContainsFunc(trace.Spans, func(span v1.TraceSpan) bool {
		return span.Name == "authority.transaction"
	}) {
		t.Fatalf("wfctl did not return the actual authority transaction trace: %+v %v", trace, err)
	}

	timer := mesh.TimerRequest{At: time.Now().UTC().Add(time.Hour),
		Command: entity.Command{Target: subject.Entity, Kind: entity.SetComponent, Key: "wfctl-timer",
			Component: entity.Component{Public: true, Data: []byte("scheduled")}}}
	for _, id := range []string{"wfctl-target-timer", "wfctl-different-timer", move.ID} {
		timer.ID = id
		if err := cluster.call(cluster.ctx, cluster.east, "/v2/timer", timer, nil); err != nil {
			t.Fatal(err)
		}
	}
	var filtered v1.EventPage
	if err := json.Unmarshal(command(management[1], "events", "watch", "-entity", wireID,
		"-type", "timer.scheduled", "-timer", "wfctl-target-timer", "-pages", "1"), &filtered); err != nil ||
		len(filtered.Events) != 1 || filtered.Events[0].TimerID != "wfctl-target-timer" || filtered.Events[0].CommandID != "" {
		t.Fatalf("official CLI watch returned another Timer or a fictitious game command: %+v %v", filtered, err)
	}

	plan := simulation.Plan{ID: move.ID, Group: "receipt-plan", Command: entity.Command{Target: subject.Entity,
		Kind: entity.SetComponent, Key: "wfctl-plan", Component: entity.Component{Public: true, Data: []byte("committed")}}}
	if err := cluster.call(cluster.ctx, cluster.east, "/v3/plan", plan, nil); err != nil {
		t.Fatal(err)
	}
	for _, replay := range []struct {
		path              string
		same, conflicting any
	}{
		{"/v2/timer", timer, mesh.TimerRequest{ID: timer.ID, At: timer.At.Add(time.Second), Command: timer.Command}},
		{"/v3/plan", plan, simulation.Plan{ID: plan.ID, Group: "conflicting", Command: plan.Command}},
	} {
		if err := cluster.call(cluster.ctx, cluster.east, replay.path, replay.same, nil); err != nil {
			t.Fatalf("canonical %s retry failed: %v", replay.path, err)
		}
		if err := cluster.call(cluster.ctx, cluster.east, replay.path, replay.conflicting, nil); !httpStatus(err, 409) {
			t.Fatalf("conflicting %s retry did not fail with HTTP 409: %v", replay.path, err)
		}
	}
	operationReceipts := make(map[v1.ReceiptOperation]v1.Receipt)
	for _, operation := range []v1.ReceiptOperation{v1.ReceiptSchedule, v1.ReceiptPlan} {
		var got v1.Receipt
		if err := json.Unmarshal(command(management[1], "entities", "receipt", "-entity", wireID,
			"-command", move.ID, "-operation", string(operation)), &got); err != nil || !got.Found || got.ID != move.ID ||
			got.Operation != operation || got.Outcome != "applied" || got.Revision <= receipt.Revision || got.Event == nil ||
			got.Event.Type != v1.OperationReceiptEventType || got.Event.CommandID != "" || got.Event.OperationID != move.ID ||
			got.Event.Operation != operation || got.Event.ID == receipt.Event.ID {
			t.Fatalf("wrong result for actual %s receipt: %+v %v", operation, got, err)
		}
		operationReceipts[operation] = got
		var lifecycle v1.EventPage
		if err := json.Unmarshal(command(management[1], "events", "watch", "-entity", wireID,
			"-operation", string(operation), "-operation-id", move.ID, "-pages", "1"), &lifecycle); err != nil {
			t.Fatal(err)
		}
		counts := make(map[string]int)
		for _, event := range lifecycle.Events {
			if event.Operation != operation || event.OperationID != move.ID || event.CommandID != "" {
				t.Fatalf("native query crossed operation namespaces: %+v", event)
			}
			payload := event.Payload.(map[string]any)
			if event.Type == "command.committed" && (payload["revision"] != strconv.FormatInt(got.Revision, 10) ||
				event.TraceID == "" || event.SpanID == "" || event.StateVersion != got.Version) {
				t.Fatalf("native operation commit differs from the persisted receipt: %+v %+v", event, got)
			}
			if event.Type == "command.rejected" && payload["reason"] != "operation_conflict" {
				t.Fatalf("operation rejection lost its actual reason: %+v", event)
			}
			counts[event.Type]++
		}
		for eventType, want := range map[string]int{"command.accepted": 3, "command.committed": 1, "command.replayed": 1, "command.rejected": 1} {
			if counts[eventType] != want {
				t.Fatalf("scope %s returned %+v events, want %d %s", operation, counts, want, eventType)
			}
		}
	}
	if operationReceipts[v1.ReceiptSchedule].Event.ID == operationReceipts[v1.ReceiptPlan].Event.ID {
		t.Fatal("independent receipt namespaces collided")
	}

	watchOutput, stopWatch := startWfctlWatch(t, cluster, binary, management[1])
	readPage := func() v1.EventPage {
		t.Helper()
		select {
		case page, open := <-watchOutput:
			if !open {
				t.Fatal("wfctl closed stdout before the next native event page")
			}
			return page
		case <-time.After(12 * time.Second):
			t.Fatal("wfctl did not receive a native event page within the fixture timeout")
			return v1.EventPage{}
		}
	}
	prior := readPage()
	if prior.SourceID != "east" || prior.Next.Generation == "" || len(prior.Gap) != 0 {
		t.Fatalf("unexpected CLI watch baseline: source=%q, generation=%q, gap=%v", prior.SourceID, prior.Next.Generation, prior.Gap)
	}
	cluster.eastProcess.stop()
	cluster.eastProcess = cluster.startWorkerAtStore("east-wfctl-restarted", "east", cluster.store,
		"-management-listen", management[1], "-management-traces")
	for {
		next := readPage()
		if next.Next.Generation == prior.Next.Generation {
			continue
		}
		if next.SourceID != prior.SourceID || !slices.Contains(next.Gap, "generation_changed") {
			t.Fatalf("wfctl changed generation without reporting a gap: %+v", next)
		}
		break
	}
	stopWatch()
	assertWfctlWatchTimeout(t, cluster, binary, management[1])
	for _, endpoint := range management[:2] {
		var recovered v1.Receipt
		if err := json.Unmarshal(command(endpoint, "entities", "receipt", "-entity", wireID, "-command", move.ID), &recovered); err != nil ||
			recovered.Event == nil || recovered.Event.ID != receipt.Event.ID ||
			recovered.Event.InstanceID == receipt.Event.InstanceID || recovered.Revision != receipt.Revision {
			t.Fatalf("durable business record changed across source or restart: %+v %v", recovered, err)
		}
	}
	for _, endpoint := range management[:2] {
		for operation, baseline := range operationReceipts {
			var got v1.Receipt
			if err := json.Unmarshal(command(endpoint, "entities", "receipt", "-entity", wireID,
				"-command", move.ID, "-operation", string(operation)), &got); err != nil || !baseline.SameOutcome(got) ||
				got.Event == nil || got.Event.InstanceID == baseline.Event.InstanceID {
				t.Fatalf("operation receipt %s changed after replacement or reader switch: %+v %v", operation, got, err)
			}
		}
	}
	t.Logf("all three business records for %s survived reading West and a different East generation", move.ID)

}

// startWfctlWatch consumes the real process stdout continuously so process exit
// exercises signal cancellation of its live HTTP stream rather than a closed pipe.
func startWfctlWatch(t *testing.T, cluster *authorityCluster, binary, endpoint string) (<-chan v1.EventPage, func()) {
	t.Helper()
	var stderr bytes.Buffer
	process := exec.CommandContext(cluster.ctx, binary, "events", "watch", "-runtime", "http://"+endpoint, "-timeout", "30s")
	process.Stderr = &stderr
	stdout, err := process.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := process.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	pages := make(chan v1.EventPage)
	var scanError error
	go func() {
		defer close(pages)
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 4096), v1.MaxPayload+2)
		for scanner.Scan() {
			var page v1.EventPage
			if err := json.Unmarshal(scanner.Bytes(), &page); err != nil {
				scanError = err
				return
			}
			select {
			case pages <- page:
			case <-done:
				continue
			}
		}
		scanError = scanner.Err()
	}()
	waited := false
	t.Cleanup(func() {
		if !waited {
			close(done)
			_ = process.Process.Kill()
			for range pages {
			}
			_ = process.Wait()
		}
	})
	return pages, func() {
		t.Helper()
		close(done)
		waited = true
		if err := process.Process.Signal(os.Interrupt); err != nil {
			_ = process.Process.Kill()
			for range pages {
			}
			_ = process.Wait()
			t.Fatal(err)
		}
		for range pages {
		}
		var exit *exec.ExitError
		if err := process.Wait(); !errors.As(err, &exit) || exit.ExitCode() != 130 ||
			strings.TrimSpace(stderr.String()) != "context canceled" || scanError != nil {
			t.Fatalf("interrupt exit = %v, stderr=%q, scan=%v", err, stderr.String(), scanError)
		}
		t.Log("wfctl resumed with a generation gap after a real Worker restart and exited 130 on interrupt")
	}
}

func assertWfctlWatchTimeout(t *testing.T, cluster *authorityCluster, binary, endpoint string) {
	t.Helper()
	var stderr bytes.Buffer
	process := exec.CommandContext(cluster.ctx, binary, "events", "watch", "-runtime", "http://"+endpoint, "-timeout", "750ms")
	process.Stderr = &stderr
	output, err := process.Output()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 || strings.TrimSpace(stderr.String()) != "context deadline exceeded" {
		t.Fatalf("duration exit = %v, stderr=%q", err, stderr.String())
	}
	scanner := bufio.NewScanner(bytes.NewReader(output))
	scanner.Buffer(make([]byte, 4096), v1.MaxPayload+2)
	received := 0
	for scanner.Scan() {
		var page v1.EventPage
		if err := json.Unmarshal(scanner.Bytes(), &page); err != nil || page.SourceID != "east" || page.Next.Generation == "" {
			t.Fatalf("timeout interrupted an NDJSON page: %+v %v", page, err)
		}
		received++
	}
	if received == 0 || scanner.Err() != nil {
		t.Fatalf("timeout test did not consume live pages: pages=%d, error=%v", received, scanner.Err())
	}
	t.Logf("wfctl timeout exited 1 after %d complete NDJSON pages", received)
}
