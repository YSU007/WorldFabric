package profilemesh

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/protocol/mesh"
)

func TestQueryPreservesOldWorkerOverflow(t *testing.T) {
	mux := http.NewServeMux()
	config := mesh.Config{ClientToken: "observations", Secret: "peer"}
	mux.HandleFunc("POST /v1/query", func(w http.ResponseWriter, r *http.Request) {
		if !mesh.Authorized(r, config.ClientToken) {
			t.Error("unexpected query credentials")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		mesh.WriteError(w, http.StatusServiceUnavailable, "response_limit", "legacy oversized response")
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	runtime, err := New(config, []string{server.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	rect, _ := interest.Rectangle(foundation.Bounds{})
	if views, err := runtime.Query(context.Background(), rect); !errors.Is(err, ErrUnavailable) || !mesh.ResponseLimited(err) || views != nil {
		t.Fatalf("legacy worker query returned %v, %v", views, err)
	}
}

func TestCandidateRuntimeSignalsLegacyWorkerAndPeer(t *testing.T) {
	for _, peer := range []bool{false, true} {
		config := mesh.Config{ClientToken: "observations", Secret: "peer"}
		mux := http.NewServeMux()
		if peer {
			mux.HandleFunc("POST "+mesh.CandidateQueryPath, func(w http.ResponseWriter, r *http.Request) {
				if !mesh.Authorized(r, config.Secret) {
					t.Error("candidate query did not send peer credentials")
				}
				mesh.WriteError(w, http.StatusNotImplemented, mesh.CandidateUnsupported, "legacy peer")
			})
		}
		server := httptest.NewServer(mux)
		runtime, err := New(config, []string{server.URL}, nil)
		if err != nil {
			server.Close()
			t.Fatal(err)
		}
		_, err = runtime.QueryCandidates(context.Background(), []foundation.Bounds{{}}, "troop")
		server.Close()
		if !errors.Is(err, profile.ErrCandidateQueryUnsupported) {
			t.Fatalf("legacy entry or peer did not signal safe fallback: %v", err)
		}
	}
}

func TestChunkCandidateRuntimeSignalsLegacyEntryWithPreciseCandidateSupport(t *testing.T) {
	config := mesh.Config{ClientToken: "observations", Secret: "peer"}
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+mesh.CandidateQueryPath, func(w http.ResponseWriter, r *http.Request) {
		// An f88e380 entry exposes the endpoint and strictly decodes
		// requests without the new chunk_coverage field.
		var legacy struct {
			mesh.PageCursor
			Bounds     foundation.Bounds   `json:"bounds"`
			Regions    []foundation.Bounds `json:"regions,omitempty"`
			GlobalKind string              `json:"global_kind,omitempty"`
		}
		if err := mesh.Decode(w, r, &legacy); err != nil {
			mesh.WriteError(w, http.StatusBadRequest, "invalid_request", "invalid mesh request")
			return
		}
		mesh.WriteJSON(w, http.StatusOK, nil)
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	runtime, err := New(config, []string{server.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	mask, err := interest.NewChunkCoverage(foundation.GridCoord{}, foundation.GridCoord{}, 4)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runtime.QueryChunkCandidates(ctx, foundation.Bounds{}, mask, "troop"); !errors.Is(err, profile.ErrCandidateQueryUnsupported) {
		t.Fatalf("legacy decoder did not trigger fallback for coverage: %v", err)
	}
	if _, err := runtime.QueryCandidates(ctx, []foundation.Bounds{{}}, "troop"); err != nil {
		t.Fatalf("precise candidate request failed against prior version: %v", err)
	}
}
