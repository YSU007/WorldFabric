package profilemesh

import (
	"context"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/protocol/mesh"
)

func TestCellSetNetworkQueries(t *testing.T) {
	left := foundation.Bounds{Min: foundation.Vec2{X: -6, Y: -1}, Max: foundation.Vec2{X: -2, Y: 1}}
	middle := foundation.Bounds{Min: foundation.Vec2{X: -2, Y: -1}, Max: foundation.Vec2{X: 2, Y: 1}}
	right := foundation.Bounds{Min: foundation.Vec2{X: 2, Y: -1}, Max: foundation.Vec2{X: 6, Y: 1}}
	layout, err := partition.NewFixed(foundation.Bounds{Min: left.Min, Max: right.Max}, []partition.Cell{
		{ID: "right", Bounds: right}, {ID: "middle", Bounds: middle}, {ID: "left", Bounds: left},
	})
	if err != nil {
		t.Fatal(err)
	}
	region, err := interest.CellSet(layout, "right", "left", "right")
	if err != nil {
		t.Fatal(err)
	}
	leftClosed := foundation.Bounds{Min: left.Min, Max: foundation.Vec2{
		X: math.Nextafter(-2, -6), Y: math.Nextafter(1, -1),
	}}
	rightClosed := foundation.Bounds{Min: right.Min, Max: foundation.Vec2{
		X: math.Nextafter(6, 2), Y: math.Nextafter(1, -1),
	}}
	box := foundation.Bounds{Min: leftClosed.Min, Max: rightClosed.Max}
	wantSelection := mesh.ReplicaRequest{Bounds: box, Regions: []foundation.Bounds{leftClosed, rightClosed}}
	// Intentionally send conservative rows even on the candidate endpoints.
	rows := []entity.View{
		{ID: 1, Version: 1, Position: foundation.Vec2{X: -4}},
		{ID: 2, Version: 1, Position: foundation.Vec2{}},
		{ID: 3, Version: 1, Position: foundation.Vec2{X: -2}}, // belongs to unselected middle
		{ID: 4, Version: 1, Position: foundation.Vec2{X: 2}},  // belongs to selected right
		{ID: 5, Version: 1, Position: foundation.Vec2{X: 4}},
		{ID: 6, Version: 1, Position: foundation.Vec2{X: 6}},       // world maximum
		{ID: 7, Version: 1, Position: foundation.Vec2{X: 4, Y: 1}}, // open upper edge
		{ID: 8, Version: 1, Position: leftClosed.Max},              // greatest owned coordinate
	}
	wantIDs := []foundation.EntityID{1, 4, 5, 8}
	config := mesh.Config{World: "world", Space: "space", Secret: "cell-peer", ClientToken: "cell-client"}

	for _, test := range []struct {
		name, operation       string
		legacy, retain, paged bool
	}{
		{name: "ordinary", operation: "query"},
		{name: "paged snapshot", operation: "snapshot", paged: true},
		{name: "retained tiles", operation: "observe", retain: true},
		{name: "legacy ordinary", operation: "query", legacy: true},
		{name: "legacy snapshot", operation: "snapshot", legacy: true},
		{name: "legacy retained bounds", operation: "observe", legacy: true, retain: true},
		{name: "legacy anonymous bounds", operation: "observe", legacy: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			observer := &profile.Observer{ID: strings.Repeat("a", 32), Serial: 2}
			checkOperation := func(operation mesh.ObserverOperation) {
				if !operation.ValidIdentity() || operation.World != config.World || operation.Space != config.Space ||
					operation.ID != observer.ID || operation.Serial != observer.Serial || operation.ValidUntilUnixMS <= 0 {
					t.Errorf("wrong observer operation: %+v", operation)
				}
			}
			checkSelection := func(selection mesh.ReplicaRequest) {
				if !reflect.DeepEqual(selection, wantSelection) {
					t.Errorf("wrong CellSet candidate selection: %+v", selection)
				}
			}
			var candidates, pages, observedCandidates, observedBounds, boundingPages, boundingQueries, releases atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				token := config.Secret
				if r.URL.Path == "/v1/query" || r.URL.Path == mesh.QueryPagePath {
					token = config.ClientToken
				}
				if r.Method != http.MethodPost || !mesh.Authorized(r, token) {
					t.Errorf("unexpected method or credentials for %s", r.URL.Path)
					mesh.WriteError(w, http.StatusUnauthorized, "unauthorized", "fixture")
					return
				}
				switch r.URL.Path {
				case mesh.CandidateQueryPath, mesh.CandidatePagePath:
					var request mesh.CandidatePageRequest
					if mesh.Decode(w, r, &request) != nil {
						t.Error("invalid candidate request")
						return
					}
					checkSelection(request.Selection())
					if r.URL.Path == mesh.CandidatePagePath {
						pages.Add(1)
						mesh.WriteJSON(w, http.StatusOK, mesh.ObservationPage[entity.View]{
							Pages: 1, TopologyVersion: 3, Items: rows,
						})
						return
					}
					candidates.Add(1)
					switch {
					case test.legacy:
						http.NotFound(w, r)
					case test.paged:
						mesh.WriteError(w, http.StatusServiceUnavailable, "response_limit", "fixture")
					default:
						mesh.WriteJSON(w, http.StatusOK, rows)
					}
				case mesh.ObservedCandidateQueryPath:
					observedCandidates.Add(1)
					var request mesh.ObservedCandidateQuery
					if mesh.Decode(w, r, &request) != nil {
						t.Error("invalid observed candidate request")
						return
					}
					checkOperation(request.ObserverOperation)
					checkSelection(request.Selection())
					if test.legacy {
						http.NotFound(w, r)
						return
					}
					mesh.WriteJSON(w, http.StatusOK, rows)
				case mesh.ObservedQueryPath:
					observedBounds.Add(1)
					var request mesh.ObservedQuery
					if mesh.Decode(w, r, &request) != nil {
						t.Error("invalid observed bounds request")
						return
					}
					checkOperation(request.ObserverOperation)
					if request.Bounds != box {
						t.Errorf("legacy observation used wrong bounds: %+v", request.Bounds)
					}
					if !test.legacy || !test.retain {
						http.NotFound(w, r)
						return
					}
					mesh.WriteJSON(w, http.StatusOK, rows)
				case mesh.QueryPagePath:
					boundingPages.Add(1)
					var request mesh.QueryPageRequest
					if mesh.Decode(w, r, &request) != nil || request.Bounds != box {
						t.Errorf("invalid legacy bounds page request: %+v", request)
					}
					http.NotFound(w, r)
				case "/v1/query":
					boundingQueries.Add(1)
					var bounds foundation.Bounds
					if mesh.Decode(w, r, &bounds) != nil || bounds != box {
						t.Errorf("invalid legacy bounds query: %+v", bounds)
					}
					mesh.WriteJSON(w, http.StatusOK, rows)
				case mesh.ReleaseObserverPath:
					releases.Add(1)
					var operation mesh.ObserverOperation
					if mesh.Decode(w, r, &operation) != nil {
						t.Error("invalid observer release request")
						return
					}
					checkOperation(operation)
					mesh.WriteJSON(w, http.StatusOK, mesh.Empty{})
				default:
					t.Errorf("unexpected wire route %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			runtime, err := New(config, []string{server.URL}, server.Client())
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			var views []entity.View
			switch test.operation {
			case "query":
				views, err = runtime.Query(ctx, region)
			case "snapshot":
				views, err = runtime.QuerySnapshot(ctx, region)
			case "observe":
				if test.legacy {
					observer.Route = server.URL
				}
				views, err = runtime.QueryObserved(ctx, observer, region)
			}
			gotIDs := make([]foundation.EntityID, len(views))
			for i, view := range views {
				gotIDs[i] = view.ID
			}
			if err != nil || !slices.Equal(gotIDs, wantIDs) {
				t.Fatalf("CellSet query = %v, %v, want %v", gotIDs, err, wantIDs)
			}
			if test.operation == "observe" {
				expectCellSetCalls(t, observedCandidates.Load(), true, mesh.ObservedCandidateQueryPath)
				expectCellSetCalls(t, observedBounds.Load(), test.legacy, mesh.ObservedQueryPath)
				if test.legacy && candidates.Load() == 0 {
					t.Fatal("legacy retained fallback never tried the stateless Candidate protocol")
				}
				if test.retain {
					if observer.Route != server.URL || releases.Load() != 0 {
						t.Fatalf("retained observer route = %q, releases = %d", observer.Route, releases.Load())
					}
					runtime.ReleaseObservation(ctx, observer)
				}
				if observer.Route != "" || releases.Load() != 1 {
					t.Fatalf("observer route = %q, releases = %d after anonymous fallback or explicit release",
						observer.Route, releases.Load())
				}
			} else if candidates.Load() != 1 || observedCandidates.Load() != 0 || observedBounds.Load() != 0 {
				t.Fatalf("stateless tile/observed tile/observed bounds calls = %d/%d/%d",
					candidates.Load(), observedCandidates.Load(), observedBounds.Load())
			}
			expectCellSetCalls(t, pages.Load(), test.paged, mesh.CandidatePagePath)
			expectCellSetCalls(t, boundingPages.Load(), test.legacy && test.operation == "snapshot", mesh.QueryPagePath)
			expectCellSetCalls(t, boundingQueries.Load(), test.legacy && !test.retain, "/v1/query")
		})
	}
}

func expectCellSetCalls(t *testing.T, got int32, called bool, path string) {
	t.Helper()
	var want int32
	if called {
		want = 1
	}
	if got != want {
		t.Errorf("%s calls = %d, want %d", path, got, want)
	}
}
