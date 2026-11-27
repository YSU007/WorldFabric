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
