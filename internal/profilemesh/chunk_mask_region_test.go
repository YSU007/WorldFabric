package profilemesh

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/protocol/mesh"
)

func TestOversizedChunkSetQueryPrefersWireMaskAndFallsBackPrecisely(t *testing.T) {
	const size = 4
	chunks := make([]foundation.GridCoord, profile.MaxCandidateRegions+1)
	for i := range chunks {
		chunks[i] = foundation.GridCoord{X: 2*int64(i) - 12, Y: -3}
	}
	region, err := interest.ChunkSet(size, chunks...)
	if err != nil {
		t.Fatal(err)
	}
	point := func(chunk foundation.GridCoord) foundation.Vec2 {
		return foundation.Vec2{X: size*float64(chunk.X) + 1, Y: size*float64(chunk.Y) + 1}
	}
	left := point(chunks[0])
	right := point(chunks[len(chunks)-1])
	hole := foundation.Vec2{X: left.X + size, Y: left.Y}
	if len(region.CandidateBounds(profile.MaxCandidateRegions)) != 0 ||
		!region.Bounds().Contains(hole) || region.Contains(hole) {
		t.Fatal("fixture does not exceed the rectangle budget or lacks an interior hole")
	}
	rows := []entity.View{
		{ID: 1, Position: left, Version: 1},
		{ID: 2, Position: hole, Version: 1},
		{ID: 3, Position: right, Version: 1},
	}

	const legacyQuery = "/v1/query"
	tests := []struct {
		name            string
		operation       string
		oldCandidate    bool
		oldObservedMask bool
		paths           []string
	}{
		{name: "current query", operation: "query", paths: []string{mesh.CandidateQueryPath}},
		{name: "current snapshot", operation: "snapshot", paths: []string{mesh.CandidateQueryPath}},
		{name: "current observed", operation: "observed", paths: []string{mesh.ObservedCandidateQueryPath}},
		{name: "legacy query", operation: "query", oldCandidate: true,
			paths: []string{mesh.CandidateQueryPath, legacyQuery}},
		{name: "legacy snapshot", operation: "snapshot", oldCandidate: true,
			paths: []string{mesh.CandidateQueryPath, mesh.QueryPagePath}},
		{name: "legacy observed with current stateless candidate", operation: "observed", oldObservedMask: true,
			paths: []string{mesh.ObservedCandidateQueryPath, mesh.CandidateQueryPath}},
		{name: "legacy observed and stateless candidates", operation: "observed", oldObservedMask: true, oldCandidate: true,
			paths: []string{mesh.ObservedCandidateQueryPath, mesh.CandidateQueryPath, mesh.ObservedQueryPath}},
	}
	config := mesh.Config{World: "world", Space: "space", Secret: "peer", ClientToken: "client"}
	const serial = 2
	observerID := strings.Repeat("a", 32)
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			checkMask := func(selection mesh.ReplicaRequest) {
				t.Helper()
				mask := selection.ChunkCoverage
				if selection.Bounds != region.Bounds() || len(selection.Regions) != 0 || selection.GlobalKind != "" ||
					!mask.Valid() || mask.Size != size {
					t.Errorf("request did not encode the exact chunk region: %+v", selection)
					return
				}
				for i, coord := range chunks {
					center := point(coord)
					if !mask.Contains(center) || (i+1 < len(chunks) && mask.Contains(foundation.Vec2{X: center.X + size, Y: center.Y})) {
						t.Errorf("mask changed the selected or skipped chunk at %v", coord)
						return
					}
				}
			}
			checkObserver := func(operation mesh.ObserverOperation) {
				t.Helper()
				if !operation.ValidIdentity() || operation.ID != observerID || operation.Serial != serial ||
					operation.World != config.World || operation.Space != config.Space {
					t.Errorf("request changed observer identity: %+v", operation)
				}
			}
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				i := int(calls.Add(1)) - 1
				if i >= len(test.paths) || r.URL.Path != test.paths[i] {
					t.Errorf("request %d used %s, wanted sequence %v", i, r.URL.Path, test.paths)
					http.NotFound(w, r)
					return
				}
				token := config.Secret
				if r.URL.Path == legacyQuery || r.URL.Path == mesh.QueryPagePath {
					token = config.ClientToken
				}
				if r.Method != http.MethodPost || !mesh.Authorized(r, token) {
					t.Errorf("unexpected method or credential for %s", r.URL.Path)
				}
				switch r.URL.Path {
				case mesh.CandidateQueryPath:
					var req mesh.CandidatePageRequest
					if err := mesh.Decode(w, r, &req); err != nil {
						t.Errorf("decode stateless candidate: %v", err)
					}
					checkMask(req.Selection())
					if test.oldCandidate {
						mesh.WriteError(w, http.StatusBadRequest, "invalid_request", "unknown chunk_coverage")
						return
					}
				case mesh.ObservedCandidateQueryPath:
					var req mesh.ObservedCandidateQuery
					if err := mesh.Decode(w, r, &req); err != nil {
						t.Errorf("decode observed candidate: %v", err)
					}
					checkObserver(req.ObserverOperation)
					checkMask(req.Selection())
					if test.oldObservedMask {
						mesh.WriteError(w, http.StatusBadRequest, "invalid_request", "unknown chunk_coverage")
						return
					}
				case mesh.ObservedQueryPath:
					var req mesh.ObservedQuery
					if err := mesh.Decode(w, r, &req); err != nil || req.Bounds != region.Bounds() {
						t.Errorf("observed fallback changed the envelope: %+v, %v", req, err)
					}
					checkObserver(req.ObserverOperation)
				case mesh.QueryPagePath:
					var req mesh.QueryPageRequest
					if err := mesh.Decode(w, r, &req); err != nil || req.Bounds != region.Bounds() {
						t.Errorf("snapshot fallback changed the envelope: %+v, %v", req, err)
					}
					mesh.WriteJSON(w, http.StatusOK, mesh.ObservationPage[entity.View]{
						Pages: 1, TopologyVersion: 3, Items: rows,
					})
					return
				case legacyQuery:
					var bounds foundation.Bounds
					if err := mesh.Decode(w, r, &bounds); err != nil || bounds != region.Bounds() {
						t.Errorf("query fallback changed the envelope: %+v, %v", bounds, err)
					}
				}
				mesh.WriteJSON(w, http.StatusOK, rows)
			}))
			defer server.Close()

			runtime, err := New(config, []string{server.URL}, server.Client())
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			observer := &profile.Observer{ID: observerID, Serial: serial}
			var views []entity.View
			switch test.operation {
			case "query":
				views, err = runtime.Query(ctx, region)
			case "snapshot":
				views, err = runtime.QuerySnapshot(ctx, region)
			case "observed":
				views, err = runtime.QueryObserved(ctx, observer, region)
			}
			if err != nil || !slices.EqualFunc(views, []entity.View{rows[0], rows[2]}, func(got, want entity.View) bool {
				return got.ID == want.ID && got.Position == want.Position && got.Version == want.Version
			}) {
				t.Fatalf("query did not return exactly the selected chunks: %v, %v", views, err)
			}
			if got := int(calls.Load()); got != len(test.paths) {
				t.Fatalf("got %d requests, want %d (%v)", got, len(test.paths), test.paths)
			}
			wantRoute := ""
			switch test.paths[len(test.paths)-1] {
			case mesh.ObservedCandidateQueryPath, mesh.ObservedQueryPath:
				wantRoute = server.URL
			}
			if observer.Route != wantRoute {
				t.Fatalf("observer route = %q, want %q", observer.Route, wantRoute)
			}
		})
	}
}
