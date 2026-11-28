package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/protocol/mesh"
)

type meshObservationGame struct {
	*fakeGame
	runtime *profilemesh.Runtime
	region  interest.Region
}

func (g meshObservationGame) Observe(ctx context.Context, _ foundation.EntityID, _ map[foundation.EntityID]struct{}) ([]entity.View, error) {
	return g.runtime.Query(ctx, g.region)
}

func TestObservationSurvivesExhaustedMeshRoutingRetries(t *testing.T) {
	var unavailable atomic.Bool
	var attempts atomic.Int32
	original := view(1, 1, 1, "held")
	meshWorker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/query" {
			t.Errorf("unexpected mesh call: %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		if unavailable.Load() {
			attempts.Add(1)
			mesh.WriteError(w, http.StatusConflict, "stale_authority", "fixture topology changed")
			return
		}
		mesh.WriteJSON(w, http.StatusOK, []entity.View{original})
	}))
	t.Cleanup(meshWorker.Close)
	runtime, err := profilemesh.New(mesh.Config{Secret: "peer", ClientToken: "trusted"}, []string{meshWorker.URL}, meshWorker.Client())
	if err != nil {
		t.Fatal(err)
	}
	region, err := interest.Circle(foundation.Vec2{}, 10)
	if err != nil {
		t.Fatal(err)
	}
	g, err := New(meshObservationGame{fakeGame: &fakeGame{}, runtime: runtime, region: region}, Config{JoinToken: joinSecret})
	if err != nil {
		t.Fatal(err)
	}
	session := joinPlayer(t, g)
	initial := observePlayer(t, g, session.Token, ObserveRequest{})
	if session.Entity != original.ID || initial.Reliable == nil || !initial.Reliable.Reset || len(initial.Positions) != 1 {
		t.Fatalf("test did not establish a baseline for the joined actor: %+v", initial)
	}
	ack := initial.Reliable.Sequence

	unavailable.Store(true)
	failed := request(g, "/v1/observe", session.Token, `{"ack":`+strconv.FormatUint(ack, 10)+`}`)
	assertStatus(t, failed, http.StatusServiceUnavailable)
	fault := decodeResponse[mesh.HTTPError](t, failed)
	if fault.Code != "unavailable" || attempts.Load() <= 1 {
		t.Fatalf("routing retries were not exposed as temporary unavailability: %q, attempts=%d", fault.Code, attempts.Load())
	}

	unavailable.Store(false)
	resumed := observePlayer(t, g, session.Token, ObserveRequest{Ack: ack})
	if resumed.Reliable != nil || resumed.PositionSequence != initial.PositionSequence+1 ||
		len(resumed.Positions) != 1 || resumed.Positions[0] != initial.Positions[0] {
		t.Fatalf("retry with the original session and ACK altered the stream: %+v", resumed)
	}
	bad := request(g, "/v1/observe", session.Token, `{"ack":99}`)
	assertStatus(t, bad, http.StatusConflict)
	if fault := decodeResponse[mesh.HTTPError](t, bad); fault.Code != "resync_required" {
		t.Fatalf("bad ACK returned %q", fault.Code)
	}
}
