package studio

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

type gatewayDiscoveryFixture struct {
	v1.Backend
	capabilities v1.Capabilities
}

func (f gatewayDiscoveryFixture) Capabilities(context.Context) (v1.Capabilities, error) {
	return f.capabilities, nil
}

func TestDiagnosticGroupBindsSameWorldSpaceAndDisjointIDs(t *testing.T) {
	base := gatewayDiscoveryFixture{capabilities: v1.Capabilities{
		WorldID: "world", EventSources: []foundation.NodeID{"east"}, Spaces: []v1.Space{{ID: "space"}},
	}}
	source := func(id foundation.NodeID, world foundation.WorldID, space foundation.SpaceID) DiagnosticSource {
		return DiagnosticSource{Role: "gateway", Backend: gatewayDiscoveryFixture{capabilities: v1.Capabilities{
			WorldID: world, NodeID: id, NodeRole: "gateway", InstanceID: string(id) + "-first", Spaces: []v1.Space{{ID: space, PlayerObservers: true}},
			EventSources: []foundation.NodeID{id}, EventTypes: []string{"aoi.enter"}, Queries: []string{v1.PlayerObserverEventQuery, v1.PlayerObserverQuery},
		}}}
	}
	gateways, err := NewDiagnosticGroup(base, []DiagnosticSource{
		source("east", "world", "space"), source("foreign-world", "other", "space"),
		source("foreign-space", "world", "other"), source("local-gateway", "world", "space"),
	})
	if err != nil {
		t.Fatal(err)
	}
	caps, err := gateways.Capabilities(context.Background())
	if err != nil || !slices.Equal(caps.EventSources, []foundation.NodeID{"east", "local-gateway"}) ||
		!slices.Equal(caps.Spaces[0].PlayerObserverEventSources, []foundation.NodeID{"local-gateway"}) ||
		!slices.Equal(caps.Spaces[0].PlayerObserverSources, []v1.PlayerObserverSource{{ID: "local-gateway", InstanceID: "local-gateway-first", History: true}}) ||
		!slices.Contains(caps.Queries, v1.PlayerObserverEventQuery) || len(base.capabilities.Spaces[0].PlayerObserverEventSources) != 0 || len(base.capabilities.Spaces[0].PlayerObserverSources) != 0 {
		t.Fatalf("incorrectly merged Gateway sources: %+v %v", caps, err)
	}
	_, err = gateways.Events(context.Background(), v1.EventQuery{World: "other", Space: "space", Worker: "foreign-world"})
	if !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("foreign world was routed to a Gateway: %v", err)
	}
	handler := New(context.Background(), gateways, nil, 0).Handler(http.NotFoundHandler())
	request := httptest.NewRequest(http.MethodGet, "http://127.0.0.1/studio/v1/capabilities", nil)
	request.Header.Set("Origin", "http://untrusted.invalid")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusForbidden {
		t.Fatalf("connected Studio Gateway capabilities leaked to another Origin: %d", recorder.Code)
	}
}

type dependentCapabilityProbe struct {
	v1.Backend
	caps v1.Capabilities
	err  error
}

func (p *dependentCapabilityProbe) Capabilities(context.Context) (v1.Capabilities, error) {
	return p.caps, p.err
}

func TestDiagnosticGroupRetainsUnavailableIdentityWithinScope(t *testing.T) {
	world := gatewayDiscoveryFixture{}
	spaces := []v1.Space{{ID: "space"}}
	gateway := &dependentCapabilityProbe{caps: v1.Capabilities{
		NodeID: "single-gateway", NodeRole: "gateway", WorldID: "world", Spaces: spaces, InstanceID: "first-instance",
	}}
	group, err := NewDiagnosticGroup(world, []DiagnosticSource{{Backend: gateway, Role: "gateway"}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if active, absent := group.discover(ctx, "world", spaces, nil); len(active) != 1 || len(absent) != 0 {
		t.Fatalf("expected connected Gateway, got %v and %v", active, absent)
	}
	gateway.err = v1.ErrUnavailable
	if active, absent := group.discover(ctx, "foreign-world", spaces, nil); len(active) != 0 || len(absent) != 0 {
		t.Fatalf("Gateway leaked into another world: %v and %v", active, absent)
	}
	if active, absent := group.discover(ctx, "world", []v1.Space{{ID: "other"}}, nil); len(active) != 0 || len(absent) != 0 {
		t.Fatalf("Gateway leaked into another Space: %v and %v", active, absent)
	}
	if _, absent := group.discover(ctx, "world", spaces, []foundation.NodeID{"single-gateway"}); len(absent) != 0 {
		t.Fatalf("an unreachable identity shadowed a world node: %v", absent)
	}
	if active, absent := group.discover(ctx, "world", spaces, nil); len(active) != 0 || len(absent) != 1 ||
		absent[0].Connection != "unavailable" || absent[0].InstanceID != "first-instance" ||
		absent[0].Ready != nil || absent[0].SampledAt == nil {
		t.Fatalf("expected last witnessed Gateway identity with unknown readiness, got %v and %v", active, absent)
	}
	gateway.err = nil
	gateway.caps.InstanceID = "second-instance"
	if active, absent := group.discover(ctx, "world", spaces, nil); len(active) != 1 ||
		active[0].cap.InstanceID != "second-instance" || len(absent) != 0 || active[0].recovery == nil ||
		active[0].recovery.Kind != v1.RecoveryManagementReconnected || active[0].recovery.At.IsZero() {
		t.Fatalf("new generation and management reconnection were not discovered: %v and %v", active, absent)
	}
	gateway.caps.WorldID = "foreign-world"
	group.discover(ctx, "world", spaces, nil)
	gateway.err = v1.ErrUnavailable
	if _, absent := group.discover(ctx, "world", spaces, nil); len(absent) != 0 {
		t.Fatalf("cached the previous identity after a scope change: %v", absent)
	}
}
