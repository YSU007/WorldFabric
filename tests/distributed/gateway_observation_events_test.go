package distributed_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/gateway"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/protocol/mesh"
)

func TestGatewayProducesNativeAuthorizedAOIEvents(t *testing.T) {
	cluster := startAuthorityCluster(t)
	addr := authorityAddresses(t, 3)
	cluster.westProcess.stop()
	cluster.westProcess = cluster.startWorkerAtStore("west-gateway-trace", "west", cluster.store,
		"-management-listen", addr[2], "-management-traces")
	const token = "gateway-native-aoi-integration"
	const gatewayID = "gateway-aoi"
	process := startService(t, cluster.work, gatewayID, buildGateway(t, cluster), "-listen", addr[0],
		"-mesh", cluster.configPath, "-worlds", cluster.west, "-join-token", token,
		"-management-listen", addr[1], "-management-id", gatewayID, "-management-traces", "-retain-remote-regions", "-session-idle-ttl", "4s")
	gatewayURL := "http://" + addr[0]
	waitHealthy(t, cluster.ctx, gatewayID, cluster.client, gatewayURL, process)
	management, err := v1.NewClient("http://"+addr[1], cluster.client)
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range []struct {
		url    string
		origin string
		want   int
	}{
		{gatewayURL + "/management/v1/capabilities", "", http.StatusNotFound},
		{"http://" + addr[1] + "/management/v1/capabilities", "https://foreign.invalid", http.StatusForbidden},
	} {
		request, err := http.NewRequestWithContext(cluster.ctx, http.MethodGet, target.url, nil)
		if err != nil {
			t.Fatal(err)
		}
		if target.origin != "" {
			request.Header.Set("Origin", target.origin)
		}
		response, err := cluster.client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != target.want {
			t.Fatalf("Gateway listener exposed diagnostics incorrectly: %d, want %d", response.StatusCode, target.want)
		}
	}
	caps, err := management.Capabilities(cluster.ctx)
	if err != nil || caps.NodeID != gatewayID || caps.NodeRole != "gateway" || caps.WorkerID != "" ||
		!slices.Contains(caps.Queries, "trace-query") || !slices.Contains(caps.EventTypes, "aoi.enter") || !slices.Contains(caps.EventTypes, "aoi.leave") ||
		!slices.Contains(caps.EventTypes, "observer.created") || !slices.Contains(caps.EventTypes, "observer.closed") {
		t.Fatalf("wrong Gateway capabilities: %+v %v", caps, err)
	}
	q := v1.EventQuery{World: cluster.config.World, Space: cluster.config.Space, Worker: gatewayID}
	if _, err := management.Events(cluster.ctx, v1.EventQuery{World: "another-world", Space: q.Space, Worker: q.Worker}); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("Gateway events crossed World boundary: %v", err)
	}
	var player gateway.JoinResponse
	if err := mesh.Call(cluster.ctx, cluster.client, gatewayURL, "/v1/join", token,
		profile.JoinRequest{Name: "observer", Position: foundation.Vec2{X: -1}}, &player); err != nil {
		t.Fatal(err)
	}
	npc := cluster.spawn(cluster.east, mmo.KindNPC, 1)
	q.Entity = npc.Entity
	observe := func(visible, resync bool) {
		t.Helper()
		waitFor(t, cluster.ctx, "real Gateway player's authorized view", func(ctx context.Context) error {
			var frame gateway.ObserveResponse
			if err := mesh.Call(ctx, cluster.client, gatewayURL, "/v1/observe", player.Token, gateway.ObserveRequest{Resync: resync}, &frame); err != nil {
				return err
			}
			found := slices.ContainsFunc(frame.Positions, func(item gateway.PositionUpdate) bool { return item.Entity == npc.Entity })
			if found != visible {
				return fmt.Errorf("entity %d visible=%t, wanted %t", npc.Entity, found, visible)
			}
			return nil
		})
	}
	observe(true, false)
	q.Type = "aoi.enter"
	read := func(query v1.EventQuery) v1.Event {
		t.Helper()
		page, err := management.Events(cluster.ctx, query)
		if err != nil || len(page.Events) != 1 {
			t.Fatalf("%s from actual Gateway: %+v %v", query.Type, page, err)
		}
		event := page.Events[0]
		if event.EventOrigin != v1.NativeRuntimeEvent || event.SourceID != gatewayID || event.WorkerID != "" ||
			event.SourceGeneration != caps.InstanceID || event.EntityID != query.Entity {
			t.Fatalf("incorrect Gateway event origin or scope: %+v", event)
		}
		return event
	}
	entered := read(q)
	lifecycle := v1.EventQuery{World: q.World, Space: q.Space, Worker: gatewayID, Entity: player.Entity, Type: "observer.created"}
	created := read(lifecycle)
	if created.Sequence >= entered.Sequence || created.TraceID != entered.TraceID ||
		created.Payload.(map[string]any)["reason"] != "first_projection" {
		t.Fatalf("the observed baseline did not start the Gateway observer lifecycle: %+v", created)
	}
	details := entered.Payload.(map[string]any)
	ref, _ := details["observerRef"].(string)
	if len(ref) != 32 || ref == player.Token || details["scope"] != "player_projection" ||
		details["observerEntity"] != fmt.Sprint(player.Entity) || created.Payload.(map[string]any)["observerRef"] != ref {
		t.Fatalf("incorrect session-safe AOI attribution: %+v", details)
	}
	worker, err := v1.NewClient("http://"+addr[2], cluster.client)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, cluster.ctx, "Gateway AOI event and Worker share real HTTP spans in one trace", func(ctx context.Context) error {
		gatewayTrace, err := management.Trace(ctx, v1.TraceQuery{World: q.World, Space: q.Space, Source: gatewayID, TraceID: entered.TraceID})
		if err != nil {
			return err
		}
		if len(gatewayTrace.Sources) != 1 || gatewayTrace.Sources[0].Role != "gateway" || gatewayTrace.Sources[0].WorkerID != "" ||
			gatewayTrace.Sources[0].Generation != caps.InstanceID {
			return fmt.Errorf("bad Gateway trace origin: %+v", gatewayTrace.Sources)
		}
		spans := make(map[string]v1.TraceSpan, len(gatewayTrace.Spans))
		for _, span := range gatewayTrace.Spans {
			spans[span.ID] = span
		}
		projection, ok := spans[entered.SpanID]
		ingress := spans[projection.ParentID]
		if !ok || projection.Name != "gateway.observe.projection" || ingress.Name != "POST /v1/observe" || ingress.ParentID != "" ||
			projection.EntityID != player.Entity || ingress.EntityID != player.Entity || len(projection.Links) != 1 || projection.Links[0].TraceID == entered.TraceID {
			return fmt.Errorf("AOI event did not reference the linked projection stage: %+v", gatewayTrace)
		}
		link := projection.Links[0]
		admission, err := management.Trace(ctx, v1.TraceQuery{World: q.World, Space: q.Space, Source: gatewayID, TraceID: link.TraceID})
		if err != nil || !slices.ContainsFunc(admission.Spans, func(span v1.TraceSpan) bool {
			return span.ID == link.SpanID && span.Name == "POST /v1/join" && span.ParentID == "" &&
				span.EntityID == player.Entity && span.HTTPStatus == http.StatusOK
		}) {
			return fmt.Errorf("projection did not link to actual player admission: %+v %v", admission, err)
		}
		workerTrace, err := worker.Trace(ctx, v1.TraceQuery{World: q.World, Space: q.Space, Worker: "west", TraceID: entered.TraceID})
		if err != nil {
			return err
		}
		for _, span := range workerTrace.Spans {
			parent := spans[span.ParentID]
			if strings.HasPrefix(span.Name, "POST /internal/v4/observation") &&
				parent.ParentID == projection.ID && parent.SourceID == gatewayID && parent.EntityID == player.Entity {
				return nil
			}
		}
		return fmt.Errorf("missing Worker observation with a real Gateway parent: %+v", workerTrace.Spans)
	})
	observe(true, false)
	if again := read(q); again.ID != entered.ID {
		t.Fatal("unchanged projection unexpectedly emitted another enter event")
	}
	q.After = v1.EventCursor{Generation: entered.SourceGeneration, Sequence: entered.Sequence}
	observe(true, true)
	q.Type, q.Entity = "observer.resynced", 0
	reset := read(q)
	if payload := reset.Payload.(map[string]any); payload["observerRef"] != ref || payload["reset"] != true {
		t.Fatalf("Gateway acknowledged a resync but published the wrong event: %+v", reset)
	}
	cluster.awaitCommand(cluster.east, moveRequest("native-aoi-left", npc.Entity, 31))
	observe(false, false)
	q.Type, q.Entity = "aoi.leave", npc.Entity
	left := read(q)
	if left.Sequence <= reset.Sequence || left.Payload.(map[string]any)["observerRef"] != ref {
		t.Fatalf("leave did not refer to the same committed player projection: %+v", left)
	}
	const inputID = "gateway-traced-input"
	input := profile.InputRequest{ID: inputID, Velocity: foundation.Vec2{X: 1}}
	if err := mesh.Call(cluster.ctx, cluster.client, gatewayURL, "/v1/input", player.Token, input, nil); err != nil {
		t.Fatal(err)
	}
	commandID := "mmo:" + fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("input:%d:%s", player.Entity, inputID))))
	waitFor(t, cluster.ctx, "player input shares a Gateway trace with the committed Worker command", func(ctx context.Context) error {
		page, err := worker.Events(ctx, v1.EventQuery{World: q.World, Space: q.Space, Worker: "west",
			Entity: player.Entity, Type: "command.committed", CommandID: commandID})
		if err != nil {
			return err
		}
		if len(page.Events) != 1 || page.Events[0].TraceID == "" || page.Events[0].CommandID != commandID {
			return fmt.Errorf("missing trace-linked command receipt event: %+v", page)
		}
		commandEvent := page.Events[0]
		report, err := management.Trace(ctx, v1.TraceQuery{World: q.World, Space: q.Space, Source: gatewayID, TraceID: commandEvent.TraceID})
		if err != nil {
			return err
		}
		if !slices.ContainsFunc(report.Spans, func(span v1.TraceSpan) bool { return span.Name == "POST /v1/input" && span.ParentID == "" }) {
			return fmt.Errorf("the committed input trace lacks Gateway ingress: %+v", report.Spans)
		}
		report, err = worker.Trace(ctx, v1.TraceQuery{World: q.World, Space: q.Space, Worker: "west", TraceID: commandEvent.TraceID})
		if err != nil {
			return err
		}
		if !slices.ContainsFunc(report.Spans, func(span v1.TraceSpan) bool { return span.ID == commandEvent.SpanID }) {
			return fmt.Errorf("command did not reference a real Worker span: %+v", report.Spans)
		}
		return nil
	})
	metrics, err := management.Diagnostics(cluster.ctx, q.World, q.Space)
	if err != nil || !slices.ContainsFunc(metrics, func(metric v1.Metric) bool {
		return metric.Name == "gateway.sessions" && metric.Scope == gatewayID && metric.Value == "1"
	}) {
		t.Fatalf("Gateway session metrics disagree with active session: %+v %v", metrics, err)
	}
	if again := read(lifecycle); again.ID != created.ID {
		t.Fatal("observing again or resyncing recreated a live player projection")
	}
	if err := mesh.Call(cluster.ctx, cluster.client, gatewayURL, "/v1/leave", player.Token, mesh.Empty{}, nil); err != nil {
		t.Fatal(err)
	}
	lifecycle.Type = "observer.closed"
	closed := read(lifecycle)
	if closed.Sequence <= left.Sequence || closed.TraceID == "" || closed.Payload.(map[string]any)["observerRef"] != ref ||
		closed.Payload.(map[string]any)["reason"] != "player_left" {
		t.Fatalf("explicit leave did not close the actual Gateway projection: %+v", closed)
	}
	var idle, unused gateway.JoinResponse
	for _, guest := range []struct {
		name string
		out  *gateway.JoinResponse
	}{{"idle-observer", &idle}, {"never-observed", &unused}} {
		if err := mesh.Call(cluster.ctx, cluster.client, gatewayURL, "/v1/join", token,
			profile.JoinRequest{Name: guest.name, Position: foundation.Vec2{X: -2}}, guest.out); err != nil {
			t.Fatal(err)
		}
	}
	var baseline gateway.ObserveResponse
	if err := mesh.Call(cluster.ctx, cluster.client, gatewayURL, "/v1/observe", idle.Token, gateway.ObserveRequest{}, &baseline); err != nil ||
		baseline.PositionSequence == 0 {
		t.Fatalf("idle player had no actual Gateway baseline: %+v %v", baseline, err)
	}
	lifecycle.Entity, lifecycle.Type = idle.Entity, "observer.created"
	idleCreated := read(lifecycle)
	waitFor(t, cluster.ctx, "durable idle session cleanup", func(ctx context.Context) error {
		for _, id := range []foundation.EntityID{idle.Entity, unused.Entity} {
			if _, err := worker.Entity(ctx, q.World, q.Space, id); !errors.Is(err, v1.ErrNotFound) {
				return fmt.Errorf("expired entity %d still present in the durable store: %v", id, err)
			}
		}
		return nil
	})
	lifecycle.Type = "observer.closed"
	idleClosed := read(lifecycle)
	if idleClosed.Sequence <= idleCreated.Sequence || idleClosed.Payload.(map[string]any)["reason"] != "idle_timeout" ||
		idleClosed.Payload.(map[string]any)["observerRef"] != idleCreated.Payload.(map[string]any)["observerRef"] ||
		idleClosed.Payload.(map[string]any)["observerRef"] == ref {
		t.Fatalf("idle cleanup did not close the actual second Gateway projection: %+v", idleClosed)
	}
	lifecycle.Entity = unused.Entity
	for _, kind := range []string{"observer.created", "observer.closed"} {
		lifecycle.Type = kind
		if page, err := management.Events(cluster.ctx, lifecycle); err != nil || len(page.Events) != 0 {
			t.Fatalf("unused player session fabricated an observer lifecycle: %+v %v", page, err)
		}
	}
	t.Log("real Gateway recorded one first baseline, resync and explicit close, and one baseline and idle close; the unobserved session emitted no lifecycle")
}
