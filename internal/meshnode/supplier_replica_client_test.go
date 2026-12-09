package meshnode

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

func TestLeasedReplicaClientFallbackPreservesProofErrors(t *testing.T) {
	const (
		secret  = "replica-lease-client-test"
		leaseID = "00000000000000000000000000000001"
	)
	west := mesh.Member{Node: "west", Cell: "west", Incarnation: "west-1"}
	east := mesh.Member{Node: "east", Cell: "east", Incarnation: "east-1"}
	source := meshreplica.RegionSource{
		Key: "east-source", Peer: mesh.Identity{Node: east.Node, Incarnation: east.Incarnation},
		Version: 5, Revision: 20,
	}
	selection := mesh.ReplicaRequest{
		Bounds:          foundation.Bounds{Min: foundation.Vec2{X: 1}, Max: foundation.Vec2{X: 2, Y: 1}},
		TopologyVersion: source.Version, Generation: east.Incarnation, After: 4,
	}
	deadline := time.Now().Add(meshreplica.SupplierRequestLife).UnixMilli()
	for _, tc := range []struct {
		name    string
		status  int
		code    string
		wantHop string
		stale   bool
	}{
		{name: "success", status: http.StatusOK},
		{name: "legacy missing route", status: http.StatusNotFound, wantHop: "/internal/v1/replica"},
		{name: "explicit capacity", status: http.StatusTooManyRequests, code: mesh.ReplicaLeaseLimitCode, wantHop: "/internal/v1/replica"},
		{name: "explicit response size", status: http.StatusServiceUnavailable, code: "response_limit", wantHop: mesh.ReplicaPagePath},
		{name: "stale proof", status: http.StatusConflict, code: mesh.ReplicaLeaseStaleCode, stale: true},
		{name: "authorization", status: http.StatusUnauthorized, code: "unauthorized"},
		{name: "application not found", status: http.StatusNotFound, code: "entity_not_found"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := make(chan string, 8)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls <- r.URL.Path
				switch r.URL.Path {
				case mesh.LeasedReplicaPath:
					var leased mesh.LeasedReplicaRequest
					if !readRequest(w, r, secret, &leased) {
						return
					}
					scope := leased.ReplicaLeaseScope
					if scope.World != "world" || scope.Space != "space" || scope.LeaseID != leaseID ||
						scope.Requester != (mesh.Identity{Node: west.Node, Incarnation: west.Incarnation}) ||
						scope.Supplier != source.Peer || scope.TopologyVersion != source.Version ||
						scope.TopologyRevision != source.Revision || scope.ValidUntilUnixMS != deadline ||
						leased.Replica.Generation != east.Incarnation || leased.Replica.After != selection.After {
						t.Errorf("wrong request: %+v", leased)
					}
					if tc.status == http.StatusOK {
						mesh.WriteJSON(w, tc.status, mesh.ReplicaFrame{Generation: east.Incarnation, Base: 4, Sequence: 4})
					} else if tc.code == "" {
						http.NotFound(w, r)
					} else {
						mesh.WriteError(w, tc.status, tc.code, "fixture")
					}
				case "/internal/v1/replica":
					mesh.WriteJSON(w, http.StatusOK, mesh.ReplicaFrame{Generation: east.Incarnation, Base: 4, Sequence: 4})
				case mesh.ReplicaPagePath:
					mesh.WriteError(w, http.StatusConflict, "page_stale", "fixture")
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			east.Endpoint = server.URL
			node := &Node{member: west, http: server.Client(), config: mesh.Config{World: "world", Space: "space", Secret: secret}}
			frame, size, err := node.remoteLeasedReplicaFrame(context.Background(), east, source, leaseID, deadline, selection)
			switch {
			case tc.stale:
				if !errors.Is(err, meshreplica.ErrObservationStale) {
					t.Fatal(err)
				}
			case tc.wantHop == mesh.ReplicaPagePath:
				if !statusIs(err, http.StatusConflict, "page_stale") {
					t.Fatal(err)
				}
			case tc.status == http.StatusOK || tc.wantHop != "":
				if err != nil || size <= 0 || frame.Generation != east.Incarnation {
					t.Fatalf("expected frame, got %+v %v", frame, err)
				}
			default:
				if !statusIs(err, tc.status, tc.code) {
					t.Fatalf("error unexpectedly fell back: %+v %v", frame, err)
				}
			}
			if len(calls) == 0 || <-calls != mesh.LeasedReplicaPath {
				t.Fatal("no scoped supplier request")
			}
			if tc.wantHop != "" && len(calls) != 1 {
				t.Fatalf("expected one fallback, got %d", len(calls))
			}
			if tc.wantHop != "" && <-calls != tc.wantHop {
				t.Fatalf("wrong fallback for %+v", tc)
			}
			if len(calls) != 0 {
				t.Fatalf("unexpected extra network requests: %d", len(calls))
			}
		})
	}
}
