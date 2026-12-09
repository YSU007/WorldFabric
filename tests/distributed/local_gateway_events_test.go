package distributed_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/gateway"
	"distributed_world_engine/internal/runtimeevents"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestStandaloneGatewayPublishesCommittedPlayerAOI(t *testing.T) {
	if testing.Short() {
		t.Skip("starts the native standalone Gateway and its in-process World")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	work := t.TempDir()
	binary := buildGateway(t, &authorityCluster{ctx: ctx, work: work})
	addresses := authorityAddresses(t, 2)
	const token, gatewayID = "native-local-gateway-observation", "gateway-local"
	origin := "http://" + addresses[0]
	client := mesh.NewHTTPClient()
	defer client.CloseIdleConnections()
	child := startService(t, work, gatewayID, binary, "-listen", addresses[0], "-join-token", token,
		"-management-listen", addresses[1], "-management-id", gatewayID, "-management-traces")
	waitHealthy(t, ctx, gatewayID, client, origin, child)
	management, err := v1.NewClient("http://"+addresses[1], client)
	if err != nil {
		t.Fatal(err)
	}
	caps, err := management.Capabilities(ctx)
	if err != nil || len(caps.Spaces) != 1 || caps.NodeID != gatewayID ||
		!slices.Contains(caps.EventTypes, runtimeevents.AOIEntered) || !slices.Contains(caps.EventTypes, runtimeevents.AOILeft) {
		t.Fatalf("incorrect real Gateway capability: %+v %v", caps, err)
	}
	join := func(name string, x float64) gateway.JoinResponse {
		t.Helper()
		var response gateway.JoinResponse
		if err := mesh.Call(ctx, client, origin, "/v1/join", token,
			profile.JoinRequest{Name: name, Position: foundation.Vec2{X: x}}, &response); err != nil {
			t.Fatal(err)
		}
		return response
	}
	viewer, crossing := join("observer", -1), join("moving", 1)
	if viewer.Entity == 0 || crossing.Entity == 0 || viewer.Entity == crossing.Entity {
		t.Fatal("two different admitted players are required")
	}
	var ack uint64
	observe := func(visible bool, kind interest.ChangeKind) {
		t.Helper()
		waitFor(t, ctx, "standalone Gateway committed visibility", func(ctx context.Context) error {
			var frame gateway.ObserveResponse
			if err := mesh.Call(ctx, client, origin, "/v1/observe", viewer.Token, gateway.ObserveRequest{Ack: ack}, &frame); err != nil {
				return err
			}
			found := slices.ContainsFunc(frame.Positions, func(position gateway.PositionUpdate) bool { return position.Entity == crossing.Entity })
			if found != visible || frame.Reliable == nil || frame.Reliable.Sequence <= ack ||
				!slices.ContainsFunc(frame.Reliable.Changes, func(change gateway.ReliableChange) bool {
					return change.Entity == crossing.Entity && change.Kind == kind
				}) {
				return fmt.Errorf("player projection visible=%t, wanted %t and a reliable %s", found, visible, kind)
			}
			ack = frame.Reliable.Sequence
			return nil
		})
	}
	observe(true, interest.Enter)
	if err := mesh.Call(ctx, client, origin, "/v1/input", crossing.Token,
		profile.InputRequest{ID: "move-out-of-view", Velocity: foundation.Vec2{X: 12}}, nil); err != nil {
		t.Fatal(err)
	}
	observe(false, interest.Leave)
	page, err := management.Events(ctx, v1.EventQuery{World: caps.WorldID, Space: caps.Spaces[0].ID,
		Worker: gatewayID, Entity: crossing.Entity})
	if err != nil || len(page.Events) != 2 || len(page.Gap) != 0 || page.Events[0].Type != runtimeevents.AOIEntered ||
		page.Events[1].Type != runtimeevents.AOILeft || page.Events[0].Sequence >= page.Events[1].Sequence {
		t.Fatalf("standalone Gateway lacked a coherent native enter and leave: %+v %v", page, err)
	}
	payload := page.Events[0].Payload.(map[string]any)
	ref, _ := payload["observerRef"].(string)
	if len(ref) != 32 || ref == viewer.Token {
		t.Fatal("native AOI did not use an opaque observer reference")
	}
	for _, event := range page.Events {
		payload, ok := event.Payload.(map[string]any)
		if !ok || payload["scope"] != "player_projection" || payload["observerRef"] != ref ||
			payload["observerEntity"] != fmt.Sprint(viewer.Entity) || event.SourceGeneration != caps.InstanceID ||
			event.SourceID != gatewayID || event.WorkerID != "" || event.EventOrigin != v1.NativeRuntimeEvent ||
			event.TraceID == "" || event.SpanID == "" {
			t.Fatalf("incorrect native standalone Gateway origin: %+v", event)
		}
	}
	scoped, err := management.Events(ctx, v1.EventQuery{
		World: caps.WorldID, Space: caps.Spaces[0].ID, Worker: gatewayID, Entity: crossing.Entity, PlayerObserverEntity: viewer.Entity,
	})
	if err != nil || len(scoped.Events) != 2 || scoped.Events[0].ID != page.Events[0].ID || scoped.Events[1].ID != page.Events[1].ID {
		t.Fatalf("standalone scoped projection differs from the actual emitted history: %+v (%v)", scoped, err)
	}
	t.Logf("real player %d saw native enter and leave for independently admitted player %d", viewer.Entity, crossing.Entity)
}
