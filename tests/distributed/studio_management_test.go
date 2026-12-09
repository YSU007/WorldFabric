package distributed_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/studio"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestStudioEventWatchContinuesFromEachConsumedCursor(t *testing.T) {
	cluster := startAuthorityCluster(t)
	address := authorityAddresses(t, 1)[0]
	cluster.westProcess.stop()
	cluster.westProcess = cluster.startWorkerAtStore("west-management-watch", "west", cluster.store, "-management-listen", address)
	client, err := v1.NewClient("http://"+address, cluster.client)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, cluster.ctx, "West management ready for event watch", func(ctx context.Context) error {
		_, err := client.Capabilities(ctx)
		return err
	})
	query := v1.EventQuery{World: cluster.config.World, Space: cluster.config.Space, Worker: "west", Type: "entity.created", Limit: 1}
	baseline, err := client.Events(cluster.ctx, query)
	if err != nil || len(baseline.Events) != 0 {
		t.Fatalf("unexpected initial capture: %+v %v", baseline, err)
	}
	query.After = baseline.Next
	first := cluster.spawn(cluster.west, "first-observed-by-watch", -9)
	var second foundation.EntityID
	consumed := baseline.Next
	complete := errors.New("both native spawns observed")
	err = client.WatchEvents(cluster.ctx, query, func(page v1.EventPage) error {
		if len(page.Gap) != 0 || page.Next.Generation != consumed.Generation || page.Next.Sequence < consumed.Sequence {
			return fmt.Errorf("unexpected discontinuity in West journal: %+v", page)
		}
		previous := consumed
		consumed = page.Next
		if len(page.Events) == 0 {
			return nil
		}
		event := page.Events[0]
		if event.Sequence <= previous.Sequence || event.SourceID != "west" || event.EventOrigin != v1.NativeRuntimeEvent {
			return fmt.Errorf("duplicate or misattributed committed event: %+v", event)
		}
		if second == 0 {
			if event.EntityID != first.Entity {
				return fmt.Errorf("first event belongs to a different entity: %+v", event)
			}
			second = cluster.spawn(cluster.west, "second-observed-by-watch", -7).Entity
			t.Logf("first native spawn delivered at West event sequence %d", event.Sequence)
			return nil
		}
		if event.EntityID != second {
			return fmt.Errorf("another entity was delivered after the consumed spawn: %+v", event)
		}
		t.Logf("second native spawn delivered at West event sequence %d", event.Sequence)
		return complete
	})
	if !errors.Is(err, complete) {
		t.Fatalf("watch did not continue after consuming its first event: %v", err)
	}
	query.After = consumed
	page, err := client.Events(cluster.ctx, query)
	if err != nil || len(page.Events) != 0 || len(page.Gap) != 0 {
		t.Fatalf("finite read repeated a consumed event: %+v %v", page, err)
	}
}

func TestStudioReportsFailedReadyAndDurableCommandRetry(t *testing.T) {
	cluster := startAuthorityCluster(t, func(config *mesh.Config) { config.SpatialTileDepth = 4 })
	addresses := authorityAddresses(t, 2)
	cluster.westProcess.stop()
	cluster.eastProcess.stop()
	cluster.westProcess = cluster.startWorkerAtStore("west-handoff-retry", "west", cluster.store,
		"-management-listen", addresses[0], "-management-traces")
	cluster.eastProcess = cluster.startWorkerAtStore("east-handoff-retry", "east", cluster.store,
		"-management-listen", addresses[1], "-management-traces")
	clients := make([]*v1.Client, 0, len(addresses))
	for _, address := range addresses {
		client, err := v1.NewClient("http://"+address, cluster.client)
		if err != nil {
			t.Fatal(err)
		}
		waitFor(t, cluster.ctx, "Management ready", func(ctx context.Context) error {
			_, err := client.Capabilities(ctx)
			return err
		})
		clients = append(clients, client)
	}
	before := cluster.spawn(cluster.west, "handoff-retry-subject", -8)
	tileQuery := v1.TileQuery{World: cluster.config.World, Space: cluster.config.Space, Level: 2, Width: 4, Height: 4}
	readCounts := func(west, east uint64) {
		t.Helper()
		for index, wanted := range []uint64{west, east} {
			client := clients[index]
			waitFor(t, cluster.ctx, "durable handoff tile publication", func(ctx context.Context) error {
				page, err := client.SpatialTiles(ctx, tileQuery)
				if err != nil || page.ProjectedCount != wanted || page.LogicalCount != 0 || page.Coverage != v1.TileCoverageWorker {
					return fmt.Errorf("expected Worker %d projection count %d, got %d (%s): %v",
						index, wanted, page.ProjectedCount, page.Coverage, err)
				}
				return nil
			})
		}
	}
	readCounts(1, 0)
	tileCluster, err := studio.NewCluster([]v1.Backend{clients[0], clients[1]})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tileCluster.SpatialTiles(cluster.ctx, tileQuery); !errors.Is(err, v1.ErrUnsupported) {
		t.Fatalf("durable sources must not be summed across publication timelines: %v", err)
	}
	move := moveRequest("studio-same-command-handoff-retry", before.Entity, 8)
	cluster.eastProxy.rejectReady.Store(true)
	_, failed := cluster.command(cluster.ctx, cluster.west, move)
	cluster.eastProxy.rejectReady.Store(false)
	if !httpStatus(failed, http.StatusServiceUnavailable) || cluster.eastProxy.rejected.Load() == 0 {
		t.Fatalf("the test did not observe an actual Ready failure: %v", failed)
	}
	state, err := geometryAuthorityStore(cluster).GetActive(cluster.ctx, before.Entity)
	if err != nil || state.Migration == nil || state.Migration.Stage != "ABORTED" ||
		state.Authority.Node != "west" || state.Authority.Epoch != before.Epoch {
		t.Fatalf("the first attempt did not persist an abort with West authority: %+v %v", state, err)
	}
	world, space := cluster.config.World, cluster.config.Space
	west := clients[0]
	east := clients[1]
	requireStudioHandoffCounters(t, cluster, west, "west", 0, 1)
	requireStudioHandoffCounters(t, cluster, east, "east", 0, 0)
	query := v1.EventQuery{World: world, Space: space, Worker: "west", Cell: "east", Entity: before.Entity,
		Type: "authority.handoff.ready.failed", CommandID: move.ID}
	page, err := west.Events(cluster.ctx, query)
	if err != nil || len(page.Events) != 1 {
		t.Fatalf("expected one source Ready failure: %+v %v", page, err)
	}
	failure := page.Events[0]
	payload, ok := failure.Payload.(map[string]any)
	if !ok || failure.MigrationID != state.Migration.ID || failure.EventOrigin != v1.NativeRuntimeEvent ||
		failure.EventClass != v1.EventClassDiagnostic || failure.Epoch != before.Epoch || failure.CellID != "west" || !slices.Equal(failure.RelatedCells, []foundation.CellID{"east"}) ||
		failure.TraceID == "" || failure.SpanID == "" ||
		payload["reason"] != "ready_http_error" || payload["peerStatus"] != float64(http.StatusServiceUnavailable) ||
		payload["source"] != "west" || payload["target"] != "east" || payload["revision"] != nil {
		t.Fatalf("Ready failure lost runtime evidence or claimed a transaction: %+v", failure)
	}
	abortedReceipt, err := west.Receipt(cluster.ctx, world, space, before.Entity, move.ID)
	if err != nil || abortedReceipt.Found || abortedReceipt.Event != nil {
		t.Fatalf("aborted attempt must not have a committed receipt: %+v %v", abortedReceipt, err)
	}

	activationQuery := v1.EventQuery{World: world, Space: space, Worker: "east", Entity: before.Entity,
		MigrationID: failure.MigrationID, Type: "authority.activation.confirmed"}
	if rejected, err := east.Events(cluster.ctx, activationQuery); err != nil || len(rejected.Events) != 0 {
		t.Fatalf("aborted transfer published activation: %+v %v", rejected, err)
	}

	after := cluster.awaitCommand(cluster.west, move)
	requireAuthority(t, after, before.Entity, "east", before.Epoch+1)
	readCounts(0, 1)
	t.Log("Worker tile publications converged from west=1/east=0 to west=0/east=1 after a committed durable Epoch change")
	requireStudioHandoffCounters(t, cluster, west, "west", 1, 1)
	requireStudioHandoffCounters(t, cluster, east, "east", 0, 0)
	replayed := cluster.awaitCommand(cluster.west, move)
	requireAuthority(t, replayed, before.Entity, "east", after.Epoch)
	metrics := requireStudioHandoffCounters(t, cluster, west, "west", 1, 1)
	requireStudioHandoffCounters(t, cluster, east, "east", 0, 0)
	for name, count := range map[string]string{"handoff.attempts": "2", "handoff.errors": "1"} {
		if !slices.ContainsFunc(metrics, func(metric v1.Metric) bool {
			return metric.Name == name && metric.Type == "counter" && metric.Value == count
		}) {
			t.Fatalf("expected actual West %s=%s after the replay: %+v", name, count, metrics)
		}
	}
	t.Log("West reported two attempted invocations, one call error, one acknowledged commit and one acknowledged abort")
	query.Type = "authority.handoff.stage"
	result, err := west.Events(cluster.ctx, query)
	if err != nil {
		t.Fatal(err)
	}
	var retry v1.Event
	var previousAbort v1.Event
	for _, event := range result.Events {
		payload := event.Payload.(map[string]any)
		if payload["previousMigrationId"] == failure.MigrationID {
			retry = event
		}
		if event.MigrationID == failure.MigrationID && payload["stage"] == "ABORTED" {
			previousAbort = event
		}
	}
	if previousAbort.Sequence <= failure.Sequence || retry.Sequence <= previousAbort.Sequence ||
		retry.MigrationID == failure.MigrationID || retry.Payload.(map[string]any)["stage"] != "PREPARING" {
		t.Fatalf("source history did not link the durable retry after its abort: %+v", result.Events)
	}
	receipt, err := clients[1].Receipt(cluster.ctx, world, space, before.Entity, move.ID)
	if err != nil || !receipt.Found || receipt.Revision == 0 || receipt.Epoch != after.Epoch ||
		receipt.Event == nil || receipt.Event.EventClass != v1.EventClassBusiness || receipt.Event.CommandID != move.ID {
		t.Fatalf("retry has no committed receipt: %+v %v", receipt, err)
	}
	current, err := geometryAuthorityStore(cluster).GetActive(cluster.ctx, before.Entity)
	if err != nil || current.Migration == nil || current.Migration.ID != retry.MigrationID {
		t.Fatalf("read the retried migration: %+v %v", current, err)
	}
	activation := requireHandoffActivation(cluster, east, current, "activation_notice")
	if activation.CommandID != move.ID || activation.TraceID == "" || activation.SpanID == "" || activation.TraceID != retry.TraceID {
		t.Fatalf("activation lost the retried command and trace scope: %+v", activation)
	}
	t.Logf("native Ready HTTP 503 at West seq=%d, durable Abort seq=%d, retry seq=%d, receipt revision=%d",
		failure.Sequence, previousAbort.Sequence, retry.Sequence, receipt.Revision)
	if os.Getenv("WF_STUDIO_HANDOFF_BROWSER") == "1" {
		runStudioMotionBrowser(cluster, addresses, "links a failed Ready attempt to the durable command retry",
			"WF_STUDIO_HANDOFF_COMMAND="+move.ID, "WF_STUDIO_HANDOFF_PREVIOUS="+failure.MigrationID,
			"WF_STUDIO_HANDOFF_MIGRATION="+retry.MigrationID, "WF_STUDIO_HANDOFF_RECEIPT="+receipt.Event.ID)
	}
}

func requireStudioHandoffCounters(t *testing.T, cluster *authorityCluster, client *v1.Client, worker string, committed, aborted uint64) []v1.Metric {
	t.Helper()
	caps, err := client.Capabilities(cluster.ctx)
	if err != nil {
		t.Fatal(err)
	}
	metrics, err := client.Diagnostics(cluster.ctx, cluster.config.World, cluster.config.Space)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]uint64{"handoff.outcome.committed": committed, "handoff.outcome.aborted": aborted}
	for name, count := range want {
		if !slices.Contains(caps.Diagnostics, name) || !slices.ContainsFunc(metrics, func(metric v1.Metric) bool {
			return metric.Name == name && metric.Value == strconv.FormatUint(count, 10) &&
				metric.Unit == "handoff" && metric.Type == "counter" && metric.Source == "meshnode.worker" &&
				metric.Scope == worker && metric.InstanceID == caps.InstanceID && !metric.SampledAt.IsZero()
		}) {
			t.Fatalf("%s expected %s=%d for %s; diagnostics: %+v", caps.WorkerID, name, count, caps.InstanceID, metrics)
		}
	}
	return metrics
}

func TestStudioManagementObservesDurableWorkers(t *testing.T) {
	cluster := startAuthorityCluster(t, func(c *mesh.Config) { c.ReplicaSpatialIndex = true })
	addrs := authorityAddresses(t, 2)
	cluster.westProcess.stop()
	cluster.eastProcess.stop()
	cluster.westProcess = cluster.startWorkerAtStore("west-management", "west", cluster.store, "-management-listen", addrs[0])
	cluster.eastProcess = cluster.startWorkerAtStore("east-management", "east", cluster.store, "-management-listen", addrs[1], "-management-traces")
	sources := make([]v1.Backend, 0, len(addrs))
	for _, addr := range addrs {
		b, err := v1.NewClient("http://"+addr, cluster.client)
		if err != nil {
			t.Fatal(err)
		}
		sources = append(sources, b)
	}
	source, err := studio.NewCluster(sources)
	if err != nil {
		t.Fatal(err)
	}
	var caps v1.Capabilities
	waitFor(t, cluster.ctx, "Studio Worker capabilities", func(ctx context.Context) error {
		var err error
		caps, err = source.Capabilities(ctx)
		return err
	})
	if caps.Mode != "durable-mesh" || len(caps.Spaces) != 1 || len(caps.Spaces[0].Cells) != 2 || !slices.Equal(caps.EventSources, []foundation.NodeID{"west", "east"}) {
		t.Fatalf("wrong Worker capabilities %+v", caps)
	}
	a := cluster.spawn(cluster.west, "traveler", -8)
	b := cluster.spawn(cluster.east, "resident", 12)
	q := v1.Query{World: caps.WorldID, Space: caps.Spaces[0].ID, Bounds: cluster.config.Bounds, Limit: 16}
	awaitAuthorityCounts := func(west, east uint64) {
		t.Helper()
		waitFor(t, cluster.ctx, "independent Worker authority samples", func(ctx context.Context) error {
			report, err := source.Topology(ctx, q.World, q.Space)
			if err != nil {
				return err
			}
			expected := map[foundation.NodeID]uint64{"west": west, "east": east}
			for _, node := range report.Nodes {
				count := node.Authority
				want, ok := expected[node.ID]
				if !ok || count == nil || count.Entities != want || count.TopologyVersion != report.TopologyVersion ||
					count.SampledAt.IsZero() || count.SampledAt.After(report.CollectedAt) {
					return fmt.Errorf("unexpected sample from %s: %+v", node.ID, count)
				}
				delete(expected, node.ID)
			}
			if len(expected) != 0 {
				return fmt.Errorf("missing Worker counts: %v", expected)
			}
			metrics, err := source.Diagnostics(ctx, q.World, q.Space)
			if err != nil {
				return err
			}
			for _, node := range report.Nodes {
				if !slices.ContainsFunc(metrics, func(metric v1.Metric) bool {
					return metric.Name == "worker.real" && metric.Scope == string(node.ID) && metric.InstanceID == node.InstanceID &&
						metric.SampledAt.Equal(node.Authority.SampledAt) && metric.Value == strconv.FormatUint(node.Authority.Entities, 10)
				}) {
					return fmt.Errorf("metrics did not capture the same published inventory as topology for %s", node.ID)
				}
			}
			return nil
		})
	}
	awaitAuthorityCounts(1, 1)
	waitFor(t, cluster.ctx, "both published Worker projections", func(ctx context.Context) error {
		page, err := source.Snapshot(ctx, q)
		if err != nil {
			return err
		}
		if len(page.Entities) != 2 || !hasPublishedAuthority(page.Entities, a.Entity, "west", a.Epoch) ||
			!hasPublishedAuthority(page.Entities, b.Entity, "east", b.Epoch) || page.TotalEntities != nil || page.Tick != nil {
			return fmt.Errorf("unexpected projection %+v", page)
		}
		return nil
	})
	q.Worker = "east"
	page, err := source.Snapshot(cluster.ctx, q)
	if err != nil || len(page.Entities) != 1 || page.Entities[0].ID != b.Entity || page.CountScope != "worker-projection" {
		t.Fatalf("Worker filter %+v %v", page, err)
	}
	eastQuery := q
	eastQuery.Bounds = foundation.Bounds{Min: foundation.Vec2{X: 10, Y: -1}, Max: foundation.Vec2{X: 14, Y: 1}}
	eastQuery.Cell, eastQuery.AuthorityCell, eastQuery.Kind, eastQuery.Limit = "east", "east", "resident", 1
	published, err := sources[1].Snapshot(cluster.ctx, eastQuery)
	if err != nil || len(published.Entities) != 1 || published.Entities[0].ID != b.Entity ||
		published.Entities[0].Epoch != b.Epoch || published.Next != 0 || published.Tick != nil || published.TotalEntities == nil {
		t.Fatalf("independent bounded Worker projection does not match the actual entity: %+v %v", published, err)
	}
	eastQuery.Cell = "west"
	empty, err := sources[1].Snapshot(cluster.ctx, eastQuery)
	if err != nil || len(empty.Entities) != 0 || empty.TopologyVersion != published.TopologyVersion {
		t.Fatalf("independent Worker did not apply the exact spatial Cell filter: %+v %v", empty, err)
	}
	eastQuery.Worker = "west"
	if _, err := sources[1].Snapshot(cluster.ctx, eastQuery); !errors.Is(err, v1.ErrUnsupported) {
		t.Fatalf("independent East Management returned a West projection: %v", err)
	}
	eastQuery.Space = "another-space"
	if _, err := sources[1].Snapshot(cluster.ctx, eastQuery); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("independent Worker accepted the wrong Space: %v", err)
	}
	assertNativeScalarStateWrite(t, cluster, source, caps, b)
	timer := mesh.TimerRequest{
		ID: "studio-inspection-timer", At: time.Now().UTC().Add(time.Minute),
		Command: entity.Command{Target: a.Entity, Kind: entity.SetComponent, Key: "arrival",
			Component: entity.Component{Public: true, Data: []byte("reached")}},
	}
	if err := cluster.call(cluster.ctx, cluster.west, "/v2/timer", timer, nil); err != nil {
		t.Fatal(err)
	}
	scheduledQuery := v1.EventQuery{World: q.World, Space: q.Space, Entity: a.Entity, Worker: "west", Type: "timer.scheduled"}
	waitForTimerEvent(t, cluster.ctx, source, scheduledQuery, timer.ID, "")
	before, err := source.Entity(cluster.ctx, q.World, q.Space, a.Entity)
	if err != nil || before.AuthorityWorker != "west" || before.Timers == nil || len(*before.Timers) != 1 {
		t.Fatalf("canonical west entity %+v %v", before, err)
	}
	cluster.eastProxy.rejectReady.Store(true)
	rejected := moveRequest("studio-inspection-abort", a.Entity, 7)
	if _, err := cluster.command(cluster.ctx, cluster.west, rejected); !httpStatus(err, http.StatusServiceUnavailable) {
		t.Fatalf("wanted a failed migration, got %v", err)
	}
	cluster.eastProxy.rejectReady.Store(false)
	rejectedTopology, err := source.Topology(cluster.ctx, q.World, q.Space)
	if err != nil || len(rejectedTopology.ObservedRPC) != 0 {
		t.Fatalf("a rejected RPC was reported as acknowledged: %+v %v", rejectedTopology.ObservedRPC, err)
	}
	aborted := waitForHandoffEvents(t, cluster.ctx, source, caps, a.Entity, rejected.ID, []string{"PREPARING", "FROZEN", "TRANSFERRING", "ABORTED"})
	if aborted[len(aborted)-1].Epoch != a.Epoch {
		t.Fatalf("aborted move changed epoch: %+v", aborted)
	}
	move := moveRequest("studio-inspection-handoff", a.Entity, 7)
	migrated := cluster.awaitCommand(cluster.west, move)
	requireAuthority(t, migrated, a.Entity, "east", a.Epoch+1)
	awaitAuthorityCounts(0, 2)
	acknowledged, err := source.Topology(cluster.ctx, q.World, q.Space)
	var targetGeneration, sourceGeneration string
	for _, node := range acknowledged.Nodes {
		if node.ID == "west" {
			sourceGeneration = node.InstanceID
		} else if node.ID == "east" {
			targetGeneration = node.InstanceID
		}
	}
	if err != nil || len(acknowledged.ObservedRPC) != 1 || !slices.ContainsFunc(acknowledged.ObservedRPC, func(link v1.WorkerRPCObservation) bool {
		return link.From == "west" && link.To == "east" && link.Operation == "handoff.ready" &&
			link.SourceInstanceID == sourceGeneration && link.TargetInstanceID == targetGeneration &&
			!link.AcknowledgedAt.IsZero() && !link.AcknowledgedAt.After(acknowledged.CollectedAt)
	}) {
		t.Fatalf("missing real handoff acknowledgment in topology: %+v %v", acknowledged, err)
	}
	stages := waitForHandoffEvents(t, cluster.ctx, source, caps, a.Entity, move.ID,
		[]string{"PREPARING", "FROZEN", "TRANSFERRING", "TARGET_READY", "COMMITTING", "COMMITTED", "FORWARDING"})
	if stages[0].MigrationID == aborted[0].MigrationID || stages[3].SourceID != "east" || stages[6].SourceID != "east" ||
		stages[5].Epoch != migrated.Epoch || stages[6].Epoch != migrated.Epoch {
		t.Fatalf("incorrect native stage attribution: %+v", stages)
	}
	eventMove := v1.EventQuery{World: q.World, Space: q.Space, Entity: a.Entity, Worker: stages[5].WorkerID,
		Type: "spatial.cell.changed", CommandID: move.ID}
	spatial, err := source.Events(cluster.ctx, eventMove)
	if err != nil || len(spatial.Events) != 1 {
		t.Fatalf("expected the single native crossing at the committed migration: %+v %v", spatial, err)
	}
	crossing := spatial.Events[0]
	data, ok := crossing.Payload.(map[string]any)
	commit, hasCommit := stages[5].Payload.(map[string]any)
	if !ok || !hasCommit || crossing.EventOrigin != v1.NativeRuntimeEvent || crossing.CellID != "east" ||
		crossing.MigrationID != stages[5].MigrationID || crossing.Epoch != migrated.Epoch ||
		data["revision"] != commit["revision"] || data["previousCell"] != "west" || data["targetCell"] != "east" {
		t.Fatalf("spatial evidence diverged from the committed handoff: %+v", crossing)
	}
	for _, kind := range []string{"spatial.cell.changed", "entity.state.changed"} {
		eventMove.Type = kind
		page, err := source.Events(cluster.ctx, eventMove)
		if err != nil || len(page.Events) != 1 {
			t.Fatalf("expected exactly one native %s event: %+v %v", kind, page, err)
		}
		event := page.Events[0]
		payload, ok := event.Payload.(map[string]any)
		if !ok || event.MigrationID != stages[5].MigrationID || event.TraceID != stages[5].TraceID ||
			event.StateVersion != crossing.StateVersion || payload["revision"] != commit["revision"] {
			t.Fatalf("native %s lost its authoritative handoff: %+v", kind, event)
		}
		rejectedEvent := eventMove
		rejectedEvent.CommandID = rejected.ID
		if failures, err := source.Events(cluster.ctx, rejectedEvent); err != nil || len(failures.Events) != 0 {
			t.Fatalf("aborted handoff published %s: %+v %v", kind, failures, err)
		}
	}
	var eastStages []v1.Event
	for _, stage := range stages {
		if stage.SourceID == "east" {
			eastStages = append(eastStages, stage)
		}
	}
	eventQuery := v1.EventQuery{World: caps.WorldID, Space: caps.Spaces[0].ID, Entity: a.Entity, Worker: "east", Type: "authority.handoff.stage", CommandID: move.ID, Limit: 1}
	eastFirst, err := source.Events(cluster.ctx, eventQuery)
	if err != nil || !eastFirst.More || len(eastFirst.Events) != 1 || eastFirst.Events[0].ID != eastStages[0].ID {
		t.Fatalf("native event first page %+v %v", eastFirst, err)
	}
	eventQuery.After = eastFirst.Next
	eastNext, err := source.Events(cluster.ctx, eventQuery)
	if err != nil || len(eastNext.Events) != 1 || eastNext.Events[0].ID != eastStages[1].ID {
		t.Fatalf("native event resumed page %+v %v", eastNext, err)
	}
	eastClient, err := v1.NewClient("http://"+addrs[1], cluster.client)
	if err != nil {
		t.Fatal(err)
	}
	watchDone := errors.New("event stream assertion complete")
	if err := eastClient.WatchEvents(cluster.ctx, eventQuery, func(page v1.EventPage) error {
		if page.Next != eastNext.Next || len(page.Events) != 1 || page.Events[0].ID != eastNext.Events[0].ID {
			return fmt.Errorf("watch did not resume from the finite page cursor: %+v", page)
		}
		return watchDone
	}); !errors.Is(err, watchDone) {
		t.Fatalf("native event watch %v", err)
	}
	watchURL := "http://" + addrs[1] + "/management/v1/events/watch?world=" + string(q.World) + "&space=" + string(q.Space)
	assertEventWatchLimit(t, cluster.ctx, cluster.client, watchURL)
	handler := studio.New(cluster.ctx, source, nil, time.Second).Handler(http.NotFoundHandler())
	req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1/studio/v1/events?instance="+caps.InstanceID+"&world="+string(q.World)+
		"&space="+string(q.Space)+"&worker=east&command="+move.ID, nil)
	req.RemoteAddr = "127.0.0.1:49000"
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), stages[3].ID) {
		t.Fatalf("Studio event route did not serve the configured Worker: %d %s", rec.Code, rec.Body)
	}
	replayed := cluster.awaitCommand(cluster.east, move)
	requireAuthority(t, replayed, a.Entity, "east", migrated.Epoch)
	if _, err := cluster.command(cluster.ctx, cluster.east, moveRequest(move.ID, a.Entity, 8)); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("the committed command ID accepted a different payload: %v", err)
	}
	committedQuery := v1.EventQuery{World: q.World, Space: q.Space, Worker: stages[5].WorkerID, Entity: a.Entity, Type: "command.committed", CommandID: move.ID}
	committedCommand, err := source.Events(cluster.ctx, committedQuery)
	if err != nil || len(committedCommand.Events) != 1 || committedCommand.Events[0].MigrationID != stages[5].MigrationID ||
		committedCommand.Events[0].Epoch != migrated.Epoch {
		t.Fatalf("native command commit did not match the migration: %+v %v", committedCommand, err)
	}
	for _, kind := range []string{"command.accepted", "command.replayed", "command.rejected"} {
		check := committedQuery
		check.Worker, check.Type = "east", kind
		page, err := source.Events(cluster.ctx, check)
		if err != nil || len(page.Events) == 0 || page.Events[0].EventOrigin != v1.NativeRuntimeEvent {
			t.Fatalf("missing %s event in the command audit: %+v %v", kind, page, err)
		}
		if kind == "command.rejected" {
			payload, ok := page.Events[0].Payload.(map[string]any)
			if !ok || payload["reason"] != "operation_conflict" {
				t.Fatalf("incorrect known rejection reason: %+v", page.Events[0])
			}
		}
	}

	waitForHandoffEvents(t, cluster.ctx, source, caps, a.Entity, move.ID,
		[]string{"PREPARING", "FROZEN", "TRANSFERRING", "TARGET_READY", "COMMITTING", "COMMITTED", "FORWARDING"})

	receipt, err := source.Receipt(cluster.ctx, q.World, q.Space, a.Entity, move.ID)
	if err != nil || !receipt.Found || receipt.Outcome != "applied" || receipt.Epoch != migrated.Epoch || receipt.ID != move.ID {
		t.Fatalf("durable command receipt %+v %v", receipt, err)
	}
	absent, err := source.Receipt(cluster.ctx, q.World, q.Space, a.Entity, "unknown-operation")
	if err != nil || absent.Found || absent.Outcome != "" {
		t.Fatalf("missing receipt %+v %v", absent, err)
	}
	q.Worker = ""
	waitFor(t, cluster.ctx, "Studio reconciles east authority on both Worker publications", func(ctx context.Context) error {
		page, err := source.Snapshot(ctx, q)
		if err != nil {
			return err
		}
		if len(page.Entities) != 2 || !hasPublishedAuthority(page.Entities, a.Entity, "east", migrated.Epoch) {
			return fmt.Errorf("Worker projections still transferring: %+v", page)
		}
		return nil
	})
	after, err := source.Entity(cluster.ctx, q.World, q.Space, a.Entity)
	if err != nil || after.ID != before.ID || after.AuthorityWorker != "east" || after.SpatialCell != "east" ||
		after.Epoch != migrated.Epoch || after.Timers == nil || len(*after.Timers) != 1 ||
		(*after.Timers)[0].ID != (*before.Timers)[0].ID {
		t.Fatalf("canonical east entity %+v %v", after, err)
	}
	metrics, err := source.Diagnostics(cluster.ctx, q.World, q.Space)
	if err != nil {
		t.Fatal(err)
	}
	ready := map[string]bool{}
	for _, m := range metrics {
		if m.Name == "worker.ready" && m.Value == "1" {
			ready[m.Scope] = true
		}
	}
	if !ready["west"] || !ready["east"] {
		t.Fatalf("Worker readiness does not include both processes: %+v", metrics)
	}
	for _, worker := range []string{"west", "east"} {
		var foundGoroutines, foundGC bool
		for _, metric := range metrics {
			if metric.Scope != worker || metric.Source != "go.runtime.metrics" || metric.SampledAt.IsZero() {
				continue
			}
			switch metric.Name {
			case "runtime.go.goroutines":
				count, err := strconv.ParseUint(metric.Value, 10, 64)
				foundGoroutines = err == nil && count > 0 && metric.Type == "gauge"
			case "runtime.go.gc.pauses":
				count, err := strconv.ParseUint(metric.Value, 10, 64)
				foundGC = err == nil && metric.Type == "histogram" && metric.Unit == "second" && len(metric.Buckets) > 0
				for _, bucket := range metric.Buckets {
					samples, err := strconv.ParseUint(bucket.Count, 10, 64)
					if err != nil || samples > count {
						t.Fatalf("invalid histogram count for %s: %+v", worker, metric)
					}
					count -= samples
				}
				if count != 0 {
					t.Fatalf("histogram buckets do not account for every sample: %+v", metric)
				}
			}
		}
		if !foundGoroutines || !foundGC {
			t.Fatalf("missing Worker process metrics for %s", worker)
		}
	}

	topologyURL := func(instance string, world foundation.WorldID) string {
		query := url.Values{"instance": {instance}, "world": {string(world)}, "space": {string(q.Space)}}
		return "http://127.0.0.1/studio/v1/topology?" + query.Encode()
	}
	readTopology := func() v1.TopologyReport {
		t.Helper()
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, topologyURL(caps.InstanceID, q.World), nil))
		var report v1.TopologyReport
		if response.Code != http.StatusOK || json.NewDecoder(response.Body).Decode(&report) != nil {
			t.Fatalf("unexpected topology status %d: %s", response.Code, response.Body)
		}
		return report
	}
	for _, target := range []string{topologyURL(caps.InstanceID, "other-world"), topologyURL("other-instance", q.World)} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, target, nil))
		if response.Code != http.StatusNotFound {
			t.Fatalf("topology crossed scope: %d %s", response.Code, response.Body)
		}
	}
	healthy := readTopology()
	if healthy.Partial || healthy.AssignmentSource != "durable" || len(healthy.Cells) != 2 || len(healthy.Nodes) != 2 {
		t.Fatalf("missing canonical topology or source attribution: %+v", healthy)
	}
	for _, node := range healthy.Nodes {
		if node.Connection != "connected" || node.Ready == nil || !*node.Ready || node.InstanceID == "" || node.SampledAt == nil {
			t.Fatalf("missing live Worker status: %+v", node)
		}
	}
	failedAt := time.Now()
	cluster.eastProcess.stop()
	if _, err := source.Snapshot(cluster.ctx, q); !errors.Is(err, v1.ErrUnavailable) {
		t.Fatalf("lost Worker presented as a healthy cluster: %v", err)
	}
	degraded := readTopology()
	if !degraded.Partial || degraded.TopologyVersion != healthy.TopologyVersion || len(degraded.Nodes) != 2 ||
		degraded.Nodes[0].ID != "west" || degraded.Nodes[0].Ready == nil || !*degraded.Nodes[0].Ready ||
		degraded.Nodes[1].ID != "east" || degraded.Nodes[1].Connection != "unavailable" || degraded.Nodes[1].Ready != nil {
		t.Fatalf("lost or healthy Workers were misreported during the outage: %+v", degraded)
	}
	surviving, err := sources[0].Entity(cluster.ctx, q.World, q.Space, a.Entity)
	if err != nil || surviving.AuthorityWorker != "east" || surviving.Timers == nil || len(*surviving.Timers) != 1 {
		t.Fatalf("canonical state during outage %+v %v", surviving, err)
	}
	cluster.eastProcess = cluster.startWorkerAtStore("east-management-restart", "east", cluster.store, "-management-listen", addrs[1])
	recovered := cluster.awaitCommand(cluster.east, moveRequest("studio-inspection-recovered", a.Entity, 9))
	requireAuthority(t, recovered, a.Entity, "east", migrated.Epoch+1)
	waitFor(t, cluster.ctx, "Studio resyncs after Worker restart", func(ctx context.Context) error {
		page, err := source.Snapshot(ctx, q)
		if err != nil {
			return err
		}
		if page.InstanceID == caps.InstanceID || !hasPublishedAuthority(page.Entities, a.Entity, "east", recovered.Epoch) {
			return fmt.Errorf("Worker recovery has not reached the Studio baseline: %+v", page)
		}
		return nil
	})
	eventQuery.After = eastNext.Next
	restarted, err := source.Events(cluster.ctx, eventQuery)
	if err != nil || !slices.Contains(restarted.Gap, "generation_changed") || restarted.Next.Generation == eastNext.Next.Generation {
		t.Fatalf("restarted event source did not report generation reset: %+v %v", restarted, err)
	}
	recoveryQuery := v1.EventQuery{World: q.World, Space: q.Space, Worker: "east", Entity: a.Entity, Type: "authority.persistence.recovered"}
	recovery, err := source.Events(cluster.ctx, recoveryQuery)
	if err != nil || len(recovery.Events) != 1 || recovery.Events[0].Epoch != recovered.Epoch ||
		recovery.Events[0].EventOrigin != v1.NativeRuntimeEvent || recovery.Events[0].SourceGeneration != restarted.Next.Generation {
		t.Fatalf("durable reattachment must emit one event in the new generation: %+v %v", recovery, err)
	}
	payload, ok := recovery.Events[0].Payload.(map[string]any)
	if !ok || payload["previousEpoch"] != strconv.FormatUint(uint64(migrated.Epoch), 10) {
		t.Fatalf("native recovery did not retain the former Epoch: %+v", recovery.Events[0])
	}
	afterRestart, err := source.Entity(cluster.ctx, q.World, q.Space, a.Entity)
	if err != nil || afterRestart.ID != before.ID || afterRestart.Position.X != 9 || afterRestart.Timers == nil ||
		len(*afterRestart.Timers) != 1 || (*afterRestart.Timers)[0].ID != (*before.Timers)[0].ID {
		t.Fatalf("canonical state after Worker restart %+v %v", afterRestart, err)
	}
	t.Logf("Worker loss to observed managed recovery: %s", time.Since(failedAt))
	createQuery := v1.EventQuery{World: q.World, Space: q.Space, Worker: "west", Entity: a.Entity, Type: "entity.created"}
	creation, err := source.Events(cluster.ctx, createQuery)
	if err != nil || len(creation.Events) != 1 || creation.Events[0].Epoch != a.Epoch ||
		creation.Events[0].EventOrigin != v1.NativeRuntimeEvent {
		t.Fatalf("durable entity creation event %+v %v", creation, err)
	}
	due := mesh.TimerRequest{
		ID: "studio-short-due", At: time.Now().UTC().Add(400 * time.Millisecond),
		Command: entity.Command{Target: a.Entity, Kind: entity.SetComponent, Key: "timer-proof",
			Component: entity.Component{Public: true, Data: []byte("applied")}},
	}
	if err := cluster.call(cluster.ctx, cluster.east, "/v2/timer", due, nil); err != nil {
		t.Fatal(err)
	}
	scheduleQuery := v1.EventQuery{World: q.World, Space: q.Space, Entity: a.Entity, Worker: "east", Type: "timer.scheduled"}
	scheduled := waitForTimerEvent(t, cluster.ctx, source, scheduleQuery, due.ID, "")
	if payload := scheduled.Payload.(map[string]any); payload["operationScope"] != "schedule" || scheduled.CommandID != "" {
		t.Fatalf("ordinary scheduling must keep its own operation scope: %+v", scheduled)
	}
	fireQuery := v1.EventQuery{World: q.World, Space: q.Space, Entity: a.Entity, Worker: "east", Type: "timer.fired"}
	waitForTimerEvent(t, cluster.ctx, source, fireQuery, due.ID, "applied")
	updated, err := source.Entity(cluster.ctx, q.World, q.Space, a.Entity)
	if err != nil || string(updated.Components["timer-proof"]) != "applied" {
		t.Fatalf("timer did not perform the authoritative update: %+v %v", updated, err)
	}
	remoteBefore, err := source.Entity(cluster.ctx, q.World, q.Space, b.Entity)
	if err != nil || remoteBefore.AuthorityWorker != "east" {
		t.Fatalf("timer subject missing from restarted Worker: %+v %v", remoteBefore, err)
	}
	moveTimer := mesh.TimerRequest{
		ID: "studio-timer-crosses", At: time.Now().UTC().Add(400 * time.Millisecond),
		Command: entity.Command{Target: b.Entity, Kind: entity.Move, Vector: foundation.Vec2{X: -7}},
	}
	if err := cluster.call(cluster.ctx, cluster.east, "/v2/timer", moveTimer, nil); err != nil {
		t.Fatal(err)
	}
	fireQuery.Entity = b.Entity
	// Either the source or destination may commit and publish the timer outcome.
	transferred := waitForTimerEvent(t, cluster.ctx, source, fireQuery, moveTimer.ID, "applied", "west")
	if transferred.MigrationID == "" || transferred.Epoch != remoteBefore.Epoch+1 {
		t.Fatalf("migrating timer lost migration identity or its new Epoch: %+v", transferred)
	}
	commitQuery := v1.EventQuery{World: q.World, Space: q.Space, Worker: transferred.WorkerID, Entity: b.Entity,
		Type: "authority.handoff.stage", MigrationID: transferred.MigrationID}
	commitEvents, err := source.Events(cluster.ctx, commitQuery)
	if err != nil || !slices.ContainsFunc(commitEvents.Events, func(event v1.Event) bool {
		payload, ok := event.Payload.(map[string]any)
		return ok && payload["stage"] == "COMMITTED" && payload["revision"] == transferred.Payload.(map[string]any)["revision"] &&
			event.SourceID == transferred.SourceID && event.Epoch == transferred.Epoch
	}) {
		t.Fatalf("timer did not match the committing Worker's native event: %+v %+v %v", transferred, commitEvents, err)
	}
	remoteAfter, err := source.Entity(cluster.ctx, q.World, q.Space, b.Entity)
	if err != nil || remoteAfter.Epoch != transferred.Epoch || remoteAfter.AuthorityWorker != "west" ||
		remoteAfter.Migration == nil || remoteAfter.Migration.ID != transferred.MigrationID || remoteAfter.Position.X != -7 {
		t.Fatalf("cross-Worker timer did not match the committed record: %+v %v", remoteAfter, err)
	}
	plan := simulation.Plan{
		ID: "studio-timer-plan", Group: "inspection-plan",
		Command: entity.Command{Target: a.Entity, Kind: entity.SetComponent, Key: "timer-plan",
			Component: entity.Component{Public: true, Data: []byte("active")}},
		Timers: []simulation.TimedCommand{{At: time.Now().UTC().Add(time.Hour), Command: due.Command}},
	}
	if err := cluster.call(cluster.ctx, cluster.east, "/v3/plan", plan, nil); err != nil {
		t.Fatal(err)
	}
	planned, err := source.Entity(cluster.ctx, q.World, q.Space, a.Entity)
	if err != nil || planned.Timers == nil {
		t.Fatalf("inspect committed timer plan: %+v %v", planned, err)
	}
	var plannedTimer string
	for _, actual := range *planned.Timers {
		if actual.Group == plan.Group {
			plannedTimer = actual.ID
		}
	}
	if plannedTimer == "" {
		t.Fatalf("plan's actual timer absent: %+v", planned)
	}
	created := waitForTimerEvent(t, cluster.ctx, source, scheduleQuery, plannedTimer, "")
	if payload := created.Payload.(map[string]any); payload["operationScope"] != "plan" || payload["group"] != plan.Group || created.CommandID != "" {
		t.Fatalf("planned timer must keep its own operation scope and Group: %+v", created)
	}
	plan.ID, plan.Timers = "studio-timer-plan-cancel", nil
	if err := cluster.call(cluster.ctx, cluster.east, "/v3/plan", plan, nil); err != nil {
		t.Fatal(err)
	}
	plannedCancel := scheduleQuery
	plannedCancel.Type = "timer.cancelled"
	canceled := waitForTimerEvent(t, cluster.ctx, source, plannedCancel, plannedTimer, "")
	if payload := canceled.Payload.(map[string]any); payload["operationScope"] != "plan" || canceled.CommandID != "" {
		t.Fatalf("plan cancellation was incorrectly attributed to a game command: %+v", canceled)
	}
	updated, err = source.Entity(cluster.ctx, q.World, q.Space, a.Entity)
	if err != nil {
		t.Fatal(err)
	}
	deletion := mesh.CommandRequest{ID: "studio-inspection-despawn", Command: entity.Command{Target: a.Entity, Kind: entity.Despawn}}
	cluster.awaitCommand(cluster.east, deletion)
	cluster.awaitCommand(cluster.east, deletion)
	deleteQuery := v1.EventQuery{World: q.World, Space: q.Space, Worker: "east", Entity: a.Entity, Type: "entity.deleted"}
	deleted, err := source.Events(cluster.ctx, deleteQuery)
	if err != nil || len(deleted.Events) != 1 || deleted.Events[0].Epoch != recovered.Epoch ||
		deleted.Events[0].EventOrigin != v1.NativeRuntimeEvent || deleted.Events[0].StateVersion != updated.Version {
		t.Fatalf("durable despawn event or its deduplication %+v %v", deleted, err)
	}
	deleteReceipt, err := source.Receipt(cluster.ctx, q.World, q.Space, a.Entity, deletion.ID)
	deletePayload, ok := deleted.Events[0].Payload.(map[string]any)
	if err != nil || !deleteReceipt.Found || !ok || deletePayload["revision"] != strconv.FormatInt(deleteReceipt.Revision, 10) {
		t.Fatalf("despawn event revision differs from the canonical receipt: %+v %+v %v", deleteReceipt, deletePayload, err)
	}
	if _, err := source.Entity(cluster.ctx, q.World, q.Space, a.Entity); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("deleted entity is still readable: %v", err)
	}
	cancelQuery := v1.EventQuery{World: q.World, Space: q.Space, Entity: a.Entity, Worker: "east", Type: "timer.cancelled"}
	waitForTimerEvent(t, cluster.ctx, source, cancelQuery, timer.ID, "")
	t.Log("verified native create and despawn, timer schedule, local fire, cross-worker fire and cancellation")

}

func hasPublishedAuthority(entities []v1.Entity, id foundation.EntityID, node foundation.NodeID, epoch foundation.Epoch) bool {
	for _, entity := range entities {
		if entity.ID == id && entity.AuthorityWorker == node && entity.Epoch == epoch {
			return true
		}
	}
	return false
}

func waitForHandoffEvents(t *testing.T, ctx context.Context, source v1.EventReader, caps v1.Capabilities,
	entity foundation.EntityID, command string, want []string,
) []v1.Event {
	t.Helper()
	type stage struct {
		name     string
		revision int64
		event    v1.Event
	}
	var merged []stage
	waitFor(t, ctx, "canonical stages for "+command, func(ctx context.Context) error {
		merged = nil
		for _, worker := range caps.EventSources {
			page, err := source.Events(ctx, v1.EventQuery{World: caps.WorldID, Space: caps.Spaces[0].ID, Worker: worker,
				Entity: entity, Type: "authority.handoff.stage", CommandID: command})
			if err != nil {
				return err
			}
			var last uint64
			for _, event := range page.Events {
				payload, ok := event.Payload.(map[string]any)
				if !ok || event.EventOrigin != v1.NativeRuntimeEvent || event.Sequence <= last || event.CommandID != command ||
					event.WorkerID != worker || event.MigrationID == "" || event.Timestamp.IsZero() ||
					event.Timestamp.After(page.CollectedAt) || event.EntityID != entity || event.SourceGeneration != page.Next.Generation {
					return fmt.Errorf("invalid source event %+v", event)
				}
				last = event.Sequence
				revision, _ := payload["revision"].(string)
				value, _ := strconv.ParseInt(revision, 10, 64)
				name, _ := payload["stage"].(string)
				if value <= 0 || name == "" {
					return fmt.Errorf("invalid canonical stage %+v", payload)
				}
				merged = append(merged, stage{name, value, event})
			}
		}
		slices.SortFunc(merged, func(a, b stage) int {
			if a.revision < b.revision {
				return -1
			}
			if a.revision > b.revision {
				return 1
			}
			return 0
		})
		actual := make([]string, 0, len(merged))
		for _, row := range merged {
			actual = append(actual, row.name)
			if row.event.MigrationID != merged[0].event.MigrationID {
				return fmt.Errorf("stage belongs to another migration: %+v", row.event)
			}
		}
		if !slices.Equal(actual, want) {
			return fmt.Errorf("stages %v, want %v", actual, want)
		}
		return nil
	})
	out := make([]v1.Event, 0, len(merged))
	for _, row := range merged {
		out = append(out, row.event)
	}
	t.Logf("command %s recorded transaction-ordered native stages %v", command, want)
	return out
}

func waitForTimerEvent(t *testing.T, ctx context.Context, source v1.EventReader, query v1.EventQuery, id, outcome string,
	otherWorkers ...foundation.NodeID,
) v1.Event {
	t.Helper()
	var found v1.Event
	query.TimerID = id
	workers := append([]foundation.NodeID{query.Worker}, otherWorkers...)
	waitFor(t, ctx, query.Type+" "+id, func(ctx context.Context) error {
		var matches []v1.Event
		for _, worker := range workers {
			query.Worker = worker
			page, err := source.Events(ctx, query)
			if err != nil {
				return err
			}
			matches = append(matches, page.Events...)
		}
		if len(matches) != 1 || matches[0].TimerID != id {
			return fmt.Errorf("exact Timer filter returned %d events for %s across Workers %v", len(matches), id, workers)
		}
		event := matches[0]
		payload, ok := event.Payload.(map[string]any)
		value, _ := payload["outcome"].(string)
		if !ok || payload["timerId"] != id || value != outcome || event.EventOrigin != v1.NativeRuntimeEvent || payload["deadline"] == nil {
			return fmt.Errorf("incorrect timer event %+v", event)
		}
		found = event
		return nil
	})
	return found
}

func assertEventWatchLimit(t *testing.T, ctx context.Context, client *http.Client, endpoint string) {
	t.Helper()
	for range 4 {
		var stream *http.Response
		waitFor(t, ctx, "bounded event watch admission", func(context.Context) error {
			resp, err := client.Get(endpoint)
			if err != nil {
				return err
			}
			if resp.StatusCode != http.StatusOK {
				resp.Body.Close()
				return fmt.Errorf("watch admission returned %d", resp.StatusCode)
			}
			stream = resp
			return nil
		})
		defer stream.Body.Close()
	}
	excess, err := client.Get(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer excess.Body.Close()
	if excess.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("excess watch returned %d", excess.StatusCode)
	}
}

func assertNativeScalarStateWrite(t *testing.T, cluster *authorityCluster, source *studio.Cluster, caps v1.Capabilities, target mesh.Authority) {
	t.Helper()
	ctx := cluster.ctx
	world, space := caps.WorldID, caps.Spaces[0].ID
	before, err := source.Entity(ctx, world, space, target.Entity)
	if err != nil {
		t.Fatal(err)
	}
	move := moveRequest("studio-scalar-state-write", target.Entity, 13)
	for range 2 {
		reply, err := cluster.command(ctx, cluster.east, move)
		if err != nil {
			t.Fatal(err)
		}
		requireAuthority(t, reply, target.Entity, "east", target.Epoch)
	}
	receipt, err := source.Receipt(ctx, world, space, target.Entity, move.ID)
	if err != nil || !receipt.Found || receipt.Outcome != "applied" || receipt.Version <= before.Version {
		t.Fatalf("expected the real state commit receipt: %+v %v", receipt, err)
	}
	query := v1.EventQuery{World: world, Space: space, Worker: "east", Entity: target.Entity,
		Type: "entity.state.changed", CommandID: move.ID}
	states, err := source.Events(ctx, query)
	if err != nil || states.More || len(states.Gap) != 0 || len(states.Events) != 1 {
		t.Fatalf("state change must be observed once across retry: %+v %v", states, err)
	}
	state := states.Events[0]
	payload, ok := state.Payload.(map[string]any)
	if !ok || state.EventOrigin != v1.NativeRuntimeEvent || state.StateVersion != receipt.Version ||
		state.CommandID != move.ID || state.WorkerID != "east" || state.CellID != "east" ||
		state.Epoch != receipt.Epoch || state.TopologyVersion != caps.Spaces[0].TopologyVersion ||
		payload["authorityCell"] != "east" || payload["revision"] != strconv.FormatInt(receipt.Revision, 10) ||
		payload["previousStateVersion"] != strconv.FormatUint(uint64(before.Version), 10) ||
		payload["viewVersion"] != strconv.FormatUint(uint64(receipt.ViewVersion), 10) {
		t.Fatalf("state event does not match the canonical entity and command receipt: %+v", state)
	}
	trace, err := source.Trace(ctx, v1.TraceQuery{World: world, Space: space, Worker: "east", TraceID: state.TraceID})
	if err != nil || !slices.ContainsFunc(trace.Spans, func(span v1.TraceSpan) bool {
		return span.ID == state.SpanID && span.Name == "POST /v2/command"
	}) || !slices.ContainsFunc(trace.Spans, func(span v1.TraceSpan) bool {
		return span.ParentID == state.SpanID && span.Name == "authority.transaction" && !span.Error
	}) {
		t.Fatalf("state revision lacks matching command and transaction spans: %+v %v", trace, err)
	}

	rejected := moveRequest("studio-incompatible-state-write", target.Entity, 14)
	rejected.Command.ExpectedVersion = before.Version
	if _, err := cluster.command(ctx, cluster.east, rejected); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("expected a rejected state update: %v", err)
	}
	noop := moveRequest("studio-unchanged-state-write", target.Entity, 13)
	if _, err := cluster.command(ctx, cluster.east, noop); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{rejected.ID, noop.ID} {
		query.CommandID = id
		states, err := source.Events(ctx, query)
		if err != nil || len(states.Events) != 0 {
			t.Fatalf("observed a state change for command %s: %+v %v", id, states, err)
		}
	}
}

func TestStudioObservesRejectedActivationAndTargetRecovery(t *testing.T) {
	cluster := startAuthorityCluster(t)
	addresses := authorityAddresses(t, 2)
	cluster.westProcess.stop()
	cluster.eastProcess.stop()
	transport := "http"
	flags := []string{"-management-traces"}
	if os.Getenv("WF_STUDIO_ETCD_GRPC_TRACE") == "1" {
		transport = "grpc"
		flags = append(flags, "-etcd-native-kv")
	}
	cluster.westProcess = cluster.startWorkerAtStore("west-activation-failure", "west", cluster.store,
		append([]string{"-management-listen", addresses[0]}, flags...)...)
	cluster.eastProcess = cluster.startWorkerAtStore("east-activation-failure", "east", cluster.store,
		append([]string{"-management-listen", addresses[1]}, flags...)...)
	var clients [2]*v1.Client
	for i, address := range addresses {
		client, err := v1.NewClient("http://"+address, cluster.client)
		if err != nil {
			t.Fatal(err)
		}
		clients[i] = client
	}
	before := cluster.spawn(cluster.west, "activation-failure-subject", -8)
	move := moveRequest("studio-rejected-activation", before.Entity, 8)
	cluster.eastProxy.rejectActivation.Store(true)
	after := cluster.awaitCommand(cluster.west, move)
	requireAuthority(t, after, before.Entity, "east", before.Epoch+1)
	if cluster.eastProxy.activationFailures.Load() != 1 {
		t.Fatal("an actual peer activation request was not interrupted")
	}

	store := geometryAuthorityStore(cluster)
	canonical, err := store.GetActive(cluster.ctx, before.Entity)
	if err != nil || canonical.Migration == nil || canonical.Migration.Stage != authority.Committed {
		t.Fatalf("expected durable commit despite failed activation: %+v %v", canonical, err)
	}
	query := v1.EventQuery{World: cluster.config.World, Space: cluster.config.Space, Worker: "west",
		Entity: before.Entity, MigrationID: canonical.Migration.ID, Type: "authority.activation.notice.failed"}
	events, err := clients[0].Events(cluster.ctx, query)
	if err != nil || len(events.Events) != 1 {
		t.Fatalf("source did not emit its failed notice: %+v %v", events, err)
	}
	event := events.Events[0]
	data := event.Payload.(map[string]any)
	if event.CommandID != move.ID || event.WorkerID != "west" || event.Epoch != after.Epoch ||
		event.EventClass != v1.EventClassDiagnostic || event.TraceID == "" ||
		data["reason"] != "activation_http_error" || data["peerStatus"] != float64(http.StatusServiceUnavailable) ||
		data["stage"] != "COMMITTED" || data["revision"] != strconv.FormatInt(canonical.Revision, 10) {
		t.Fatalf("notice failure contradicted the durable stage: %+v", event)
	}
	waitFor(t, cluster.ctx, "the target Worker recovers its projection from the canonical row", func(ctx context.Context) error {
		snapshot, err := clients[1].Snapshot(ctx, v1.Query{World: query.World, Space: query.Space,
			Bounds: foundation.Bounds{Min: foundation.Vec2{X: 2, Y: -2}, Max: foundation.Vec2{X: 12, Y: 2}}, Limit: 4})
		if err != nil || len(snapshot.Entities) != 1 {
			return fmt.Errorf("awaiting target projection: %+v %v", snapshot, err)
		}
		current := snapshot.Entities[0]
		if current.ID != after.Entity || current.Epoch != after.Epoch || current.AuthorityWorker != "east" || current.Position.X != 8 {
			return fmt.Errorf("wrong projected migrated entity: %+v", current)
		}
		return nil
	})
	query.Worker, query.Type = "east", "authority.activation.confirmed"
	targetEvents, err := clients[1].Events(cluster.ctx, query)
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range targetEvents.Events {
		payload := event.Payload.(map[string]any)
		if (payload["method"] != "local_commit" && payload["method"] != "work_reconciliation") || event.Epoch != after.Epoch {
			t.Fatalf("interrupted notice was reported as an acknowledged request: %+v", event)
		}
	}
	receipt, err := clients[1].Receipt(cluster.ctx, query.World, query.Space, before.Entity, move.ID)
	if err != nil || receipt.Revision != canonical.Revision || receipt.Epoch != after.Epoch {
		t.Fatalf("periodic publication did not match the durable receipt: %+v %v", receipt, err)
	}
	trace, err := clients[0].Trace(cluster.ctx, v1.TraceQuery{World: query.World, Space: query.Space, Worker: "west", TraceID: event.TraceID})
	if err != nil || !slices.ContainsFunc(trace.Spans, func(span v1.TraceSpan) bool {
		return span.ID == event.SpanID && span.EntityID == before.Entity
	}) || !slices.ContainsFunc(trace.Spans, func(span v1.TraceSpan) bool {
		return span.ParentID == event.SpanID && span.EntityID == before.Entity && span.HTTPStatus == http.StatusServiceUnavailable && span.Error
	}) || !slices.ContainsFunc(trace.Spans, func(span v1.TraceSpan) bool {
		return span.Name == "authority.transaction" && span.EntityID == before.Entity && !span.Error
	}) {
		t.Fatalf("could not recover entity-linked activation and authority spans: %+v %v", trace, err)
	}
	readSpan := "storage.etcd." + transport + ".read_txn"
	writeSpan := "storage.etcd." + transport + ".write_txn"
	if !slices.ContainsFunc(trace.Spans, func(span v1.TraceSpan) bool {
		return span.Name == readSpan && span.EntityID == before.Entity && !span.Error && span.EndTimeNS > span.StartTimeNS
	}) || !slices.ContainsFunc(trace.Spans, func(span v1.TraceSpan) bool {
		return span.Name == writeSpan && span.EntityID == before.Entity && !span.Error && span.EndTimeNS > span.StartTimeNS &&
			slices.ContainsFunc(trace.Spans, func(parent v1.TraceSpan) bool {
				return parent.ID == span.ParentID && parent.Name == "authority.transaction" && parent.EntityID == before.Entity
			})
	}) {
		t.Fatalf("move is missing scoped %s etcd read and write spans: %+v", transport, trace.Spans)
	}
	t.Logf("real %s storage read and write spans for the same entity %d", transport, before.Entity)
	targetTrace, err := clients[1].Trace(cluster.ctx, v1.TraceQuery{World: query.World, Space: query.Space, Worker: "east", TraceID: event.TraceID})
	if err != nil || !slices.ContainsFunc(targetTrace.Spans, func(span v1.TraceSpan) bool {
		return span.Name == "POST /internal/v2/ready" && span.EntityID == before.Entity && span.ParentID != ""
	}) {
		t.Fatalf("target Ready span did not retain the actual entity: %+v %v", targetTrace, err)
	}
	t.Logf("activation request HTTP 503 preserved canonical revision %d, Epoch %d and the East viewport projection", receipt.Revision, after.Epoch)
	if os.Getenv("WF_STUDIO_HANDOFF_BROWSER") == "1" {
		runStudioMotionBrowser(cluster, addresses, "shows an interrupted activation and the recovered target",
			"WF_STUDIO_HANDOFF_MIGRATION="+event.MigrationID, "WF_STUDIO_HANDOFF_COMMAND="+move.ID,
			"WF_STUDIO_HANDOFF_ENTITY="+strconv.FormatUint(uint64(before.Entity), 10),
			"WF_STUDIO_HANDOFF_EPOCH="+strconv.FormatUint(uint64(after.Epoch), 10),
			"WF_STUDIO_HANDOFF_STORAGE_TRANSPORT="+transport)
	}
}

func requireHandoffActivation(c *authorityCluster, target *v1.Client, row authority.Record, method string, alternatives ...string) v1.Event {
	c.t.Helper()
	methods := append([]string{method}, alternatives...)
	proof, err := geometryAuthorityStore(c).InspectMigration(c.ctx, row.Authority.Entity, row.Migration.ID)
	if err != nil || proof.Evidence != authority.MigrationEvidenceTerminal || proof.Revision <= 0 {
		c.t.Fatalf("canonical migration evidence unavailable: %+v %v", proof, err)
	}
	var confirmed v1.Event
	query := v1.EventQuery{World: c.config.World, Space: c.config.Space, Worker: row.Authority.Node,
		Entity: row.Authority.Entity, MigrationID: row.Migration.ID, Type: "authority.activation.confirmed"}
	waitFor(c.t, c.ctx, "target projection confirms the migrated epoch", func(ctx context.Context) error {
		page, err := target.Events(ctx, query)
		if err != nil || len(page.Events) == 0 {
			return fmt.Errorf("awaiting activation by %v: %+v %v", methods, page, err)
		}
		index := slices.IndexFunc(page.Events, func(event v1.Event) bool {
			payload, _ := event.Payload.(map[string]any)
			observed, _ := payload["method"].(string)
			return slices.Contains(methods, observed)
		})
		if index == -1 {
			return fmt.Errorf("awaiting activation by %v among actual confirmations: %+v", methods, page.Events)
		}
		confirmed = page.Events[index]
		payload, ok := confirmed.Payload.(map[string]any)
		if !ok || confirmed.EventClass != v1.EventClassLifecycle || confirmed.EventOrigin != v1.NativeRuntimeEvent ||
			confirmed.CellID != row.Authority.Cell || confirmed.WorkerID != row.Authority.Node || confirmed.Epoch != row.Authority.Epoch ||
			payload["viewVersion"] == nil {
			c.t.Fatalf("activation did not describe target publication: %+v", confirmed)
		}
		revision, revisionErr := strconv.ParseInt(fmt.Sprint(payload["revision"]), 10, 64)
		published, publishedErr := strconv.ParseInt(fmt.Sprint(payload["publicationRevision"]), 10, 64)
		if revisionErr != nil || publishedErr != nil || revision < proof.Revision || published < revision {
			c.t.Fatalf("activation did not confirm the expected durable publication: row %d, activation %+v", row.Revision, confirmed)
		}
		c.t.Logf("real %s confirmed %s in epoch %d at published revision %d (activation revision %d)",
			payload["method"], confirmed.WorkerID, confirmed.Epoch, published, revision)
		return nil
	})
	return confirmed
}

func TestPersistentTimerFailurePublishesCommittedDiagnostic(t *testing.T) {
	cluster := startAuthorityCluster(t)
	addresses := authorityAddresses(t, 2)
	cluster.westProcess.stop()
	cluster.westProcess = cluster.startWorkerAtStore("west-timer-diagnostic", "west", cluster.store,
		"-management-listen", addresses[0], "-management-traces")
	cluster.eastProcess.stop()
	cluster.eastProcess = cluster.startWorkerAtStore("east-timer-diagnostic", "east", cluster.store,
		"-management-listen", addresses[1])
	api, err := v1.NewClient("http://"+addresses[0], cluster.client)
	if err != nil {
		t.Fatal(err)
	}
	caps, err := api.Capabilities(cluster.ctx)
	if err != nil || !slices.Contains(caps.EventTypes, "timer.failed") {
		t.Fatalf("Worker omitted its native failure event capability: %+v %v", caps, err)
	}
	world, space := caps.WorldID, cluster.config.Space
	spawn := cluster.spawn(cluster.west, "timer-precondition", -8)
	initial, err := api.Entity(cluster.ctx, world, space, spawn.Entity)
	if err != nil {
		t.Fatal(err)
	}
	timer := mesh.TimerRequest{
		ID: "observable-expired-timer", At: time.Now().UTC().Add(1500 * time.Millisecond),
		Command: entity.Command{Target: spawn.Entity, Kind: entity.SetComponent, Key: "must-not-apply",
			Component: entity.Component{Public: true, Data: []byte("expired")}, ExpectedVersion: initial.Version},
	}
	if err := cluster.call(cluster.ctx, cluster.west, "/v2/timer", timer, nil); err != nil {
		t.Fatal(err)
	}
	cluster.awaitCommand(cluster.west, mesh.CommandRequest{ID: "advance-timer-precondition",
		Command: entity.Command{Target: spawn.Entity, Kind: entity.SetComponent, Key: "applied",
			Component: entity.Component{Public: true, Data: []byte("actual")}}})
	query := v1.EventQuery{World: world, Space: space, Entity: spawn.Entity, Worker: "west", Type: "timer.failed"}
	failed := waitForTimerEvent(t, cluster.ctx, api, query, timer.ID, "skipped")
	query.Type = "timer.fired"
	settled := waitForTimerEvent(t, cluster.ctx, api, query, timer.ID, "skipped")
	payload := failed.Payload.(map[string]any)
	if failed.EventClass != v1.EventClassDiagnostic || failed.Sequence <= settled.Sequence ||
		failed.Epoch != settled.Epoch || failed.StateVersion != settled.StateVersion ||
		payload["reason"] != "version_conflict" || payload["revision"] != settled.Payload.(map[string]any)["revision"] ||
		failed.CommandID != "" || failed.MigrationID != "" {
		t.Fatalf("durable diagnostic and legacy settlement do not identify the same commit: %+v %+v", failed, settled)
	}
	if failed.TraceID == "" || failed.SpanID == "" || settled.TraceID != failed.TraceID || settled.SpanID != failed.SpanID {
		t.Fatalf("committed timer events lost their actual execution span: %+v %+v", failed, settled)
	}
	waitFor(t, cluster.ctx, "actual timer execution trace", func(ctx context.Context) error {
		trace, err := api.Trace(ctx, v1.TraceQuery{World: world, Space: space, Worker: "west", TraceID: failed.TraceID})
		if err != nil {
			return err
		}
		if !slices.ContainsFunc(trace.Spans, func(span v1.TraceSpan) bool { return span.ID == failed.SpanID }) {
			return errors.New("missing original timer execution span")
		}
		return nil
	})
	kv, err := authoritykv.NewEtcd([]string{cluster.store}, cluster.client)
	if err != nil {
		t.Fatal(err)
	}
	store, err := authority.New(kv, authority.Namespace(world, space))
	if err != nil {
		t.Fatal(err)
	}
	key, err := (authority.Timer{ID: timer.ID, Command: timer.Command}).FiringKey()
	if err != nil {
		t.Fatal(err)
	}
	inspection, err := store.InspectOperations(cluster.ctx, spawn.Entity, []string{key.ID})
	if err != nil || len(inspection.Receipts) != 1 || !inspection.Receipts[0].Found ||
		inspection.Receipts[0].Outcome != authority.Skipped ||
		strconv.FormatInt(inspection.Receipts[0].Revision, 10) != payload["revision"] {
		t.Fatalf("timer diagnostic does not match the real skipped-effect receipt: %+v %v", inspection, err)
	}
	final, err := api.Entity(cluster.ctx, world, space, spawn.Entity)
	if err != nil || final.Timers == nil || len(*final.Timers) != 0 || len(final.Components["must-not-apply"]) != 0 ||
		string(final.Components["applied"]) != "actual" || final.Version != failed.StateVersion {
		t.Fatalf("expired effect changed state, version or timer queue: %+v %v", final, err)
	}
	if os.Getenv("WF_STUDIO_DURABLE_TIMER_FAILURE_BROWSER") == "1" {
		runStudioMotionBrowser(cluster, addresses, "explains a rejected durable timer effect",
			"WF_STUDIO_HANDOFF_TIMER="+timer.ID, "WF_STUDIO_HANDOFF_TRACE="+failed.TraceID,
			"WF_STUDIO_HANDOFF_REVISION="+strconv.FormatInt(inspection.Receipts[0].Revision, 10))
	}
}
