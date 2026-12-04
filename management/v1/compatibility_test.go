package v1

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
)

func TestManagementVersionAcceptsLegacyHeadersAndRejectsExplicitIncompatibility(t *testing.T) {
	for _, test := range []struct {
		name     string
		header   []string
		status   int
		expected error
	}{
		{name: "earlier v1", status: http.StatusOK},
		{name: "declared v1", header: []string{Version}, status: http.StatusOK},
		{name: "incompatible major", header: []string{"v2"}, status: http.StatusOK, expected: ErrUnsupported},
		{name: "ambiguous", header: []string{Version, "v2"}, status: http.StatusOK, expected: ErrUnsupported},
		{name: "request too large", header: []string{Version}, status: http.StatusRequestEntityTooLarge, expected: ErrRequestTooLarge},
		{name: "timeout", header: []string{Version}, status: http.StatusGatewayTimeout, expected: context.DeadlineExceeded},
	} {
		t.Run(test.name, func(t *testing.T) {
			generation := "0123456789abcdef0123456789abcdef"
			page := EventPage{SourceID: "west", CollectedAt: time.Now(),
				Events: []Event{}, Next: EventCursor{Generation: generation}}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				for _, v := range test.header {
					w.Header().Add(VersionHeader, v)
				}
				if test.status != http.StatusOK {
					w.WriteHeader(test.status)
					return
				}
				if r.URL.Path == Prefix+"/events/watch" {
					w.Header().Set("Content-Type", eventStreamMediaType)
					if err := json.NewEncoder(w).Encode(page); err != nil {
						t.Error(err)
					}
					return
				}
				w.Header().Set("Content-Type", "application/json")
				if _, err := fmt.Fprint(w, `{"apiVersion":"v1","instanceId":"worker","worldId":"world","spaces":[{"id":"space"}],"futureMember":true}`); err != nil {
					t.Error(err)
				}
			}))
			defer server.Close()
			client, err := NewClient(server.URL, server.Client())
			if err != nil {
				t.Fatal(err)
			}
			caps, err := client.Capabilities(context.Background())
			if !errors.Is(err, test.expected) || (err == nil && caps.WorldID != "world") {
				t.Fatalf("capabilities contract: %+v %v", caps, err)
			}
			stop := errors.New("received one compatible page")
			expected := test.expected
			if expected == nil {
				expected = stop
			}
			err = client.WatchEvents(context.Background(), EventQuery{World: "world", Space: "space", Worker: "west"},
				func(EventPage) error { return stop })
			if !errors.Is(err, expected) {
				t.Fatalf("watch contract: got %v want %v", err, expected)
			}
		})
	}
}

func TestManagementSerializesWideIdentifiersAsDecimalStrings(t *testing.T) {
	const maxDecimal = "18446744073709551615"
	const maxSignedDecimal = "9223372036854775807"
	sequence := uint64(math.MaxUint64)
	tick := foundation.TickID(math.MaxUint64)
	sim := foundation.SimTime(math.MaxInt64)
	event := Event{SchemaVersion: Version, EntityID: math.MaxUint64, Sequence: math.MaxUint64,
		Epoch: math.MaxUint64, StateVersion: math.MaxUint64, TopologyVersion: math.MaxUint64, LogicalTick: &tick, SimTimeNS: &sim}
	for _, contract := range []struct {
		name           string
		value          any
		unsignedFields []string
		signedFields   []string
	}{
		{"event", event, []string{"entityId", "sequence", "epoch", "stateVersion", "topologyVersion", "logicalTick"}, []string{"simTimeNs"}},
		{"entity", Entity{ID: math.MaxUint64, Epoch: math.MaxUint64, Version: math.MaxUint64, ViewVersion: math.MaxUint64},
			[]string{"id", "epoch", "version", "viewVersion"}, nil},
		{"publication", Snapshot{TopologyVersion: math.MaxUint64, ProjectionSequence: &sequence, Next: math.MaxUint64},
			[]string{"topologyVersion", "projectionSequence", "next"}, nil},
		{"logical_snapshot", Snapshot{Tick: &tick, SimTimeNS: &sim}, []string{"tick"}, []string{"simTimeNs"}},
		{"frame", Frame{Sequence: sequence, Base: sequence}, []string{"sequence", "base"}, nil},
		{"motion", EntityMotion{ID: math.MaxUint64, Version: math.MaxUint64, ViewVersion: math.MaxUint64},
			[]string{"id", "version", "viewVersion"}, nil},
		{"cursor", EventCursor{Sequence: sequence, Dropped: sequence}, []string{"sequence", "dropped"}, nil},
		{"receipt", Receipt{Epoch: math.MaxUint64, Version: math.MaxUint64, ViewVersion: math.MaxUint64, Revision: math.MaxInt64},
			[]string{"epoch", "version", "viewVersion"}, []string{"revision"}},
		{"storage", StorageEndpoint{ClusterID: sequence, MemberID: sequence, LeaderID: sequence, RaftTerm: sequence,
			ProbeTimeNS: math.MaxInt64, DBSizeBytes: sequence, DBInUseBytes: sequence},
			[]string{"clusterId", "memberId", "leaderId", "raftTerm", "dbSizeBytes", "dbInUseBytes"}, []string{"probeTimeNs"}},
	} {
		t.Run(contract.name, func(t *testing.T) {
			wire, err := json.Marshal(contract.value)
			if err != nil {
				t.Fatal(err)
			}
			var record map[string]any
			if err := json.Unmarshal(wire, &record); err != nil {
				t.Fatal(err)
			}
			for _, name := range contract.unsignedFields {
				if record[name] != maxDecimal {
					t.Errorf("unsafe %s representation: %v", name, record[name])
				}
			}
			for _, name := range contract.signedFields {
				if record[name] != maxSignedDecimal {
					t.Errorf("unsafe %s representation: %v", name, record[name])
				}
			}
		})
	}
}

func TestTopologyRoutingModesAndCompatibility(t *testing.T) {
	sampledAt := time.Now().UTC()
	ready := true
	for _, tc := range []struct {
		name, role, routing string
		ready               *bool
		wantUnavailable     bool
	}{
		{name: "earlier worker", role: "worker", ready: &ready},
		{name: "embedded authority router", role: "worker", routing: RoutingEntityAuthority, ready: &ready},
		{name: "mesh gateway ingress", role: "gateway", routing: RoutingMeshIngress},
		{name: "local gateway", role: "gateway"},
		{name: "wrong routing host", role: "worker", routing: RoutingMeshIngress, ready: &ready, wantUnavailable: true},
		{name: "unknown role", role: "router", routing: RoutingEntityAuthority, ready: &ready, wantUnavailable: true},
		{name: "missing worker readiness", role: "worker", routing: RoutingEntityAuthority, wantUnavailable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				reply(w, TopologyReport{WorldID: "world", SpaceID: "space", AssignmentSource: "unavailable",
					CollectedAt: sampledAt, Partial: true, Cells: []Cell{}, Nodes: []TopologyNode{{
						ID: "node", InstanceID: "generation", Role: tc.role, RoutingMode: tc.routing,
						Connection: "connected", SampledAt: &sampledAt, Ready: tc.ready,
					}}}, nil)
			}))
			defer server.Close()
			client, err := NewClient(server.URL, server.Client())
			if err != nil {
				t.Fatal(err)
			}
			report, err := client.Topology(context.Background(), "world", "space")
			if tc.wantUnavailable {
				if !errors.Is(err, ErrUnavailable) {
					t.Fatalf("reply with invalid topology rejected with %v", err)
				}
				return
			}
			if err != nil || len(report.Nodes) != 1 || report.Nodes[0].RoutingMode != tc.routing {
				t.Fatalf("expected routing mode %q, got %+v, %v", tc.routing, report.Nodes, err)
			}
		})
	}
}
