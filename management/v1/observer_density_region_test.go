package v1_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

func TestRegionalObserverDensityRejectsAResponseForTheFullSpace(t *testing.T) {
	now := time.Now().UTC()
	fullSpace := v1.DebugObserverDensity{
		TopologyVersion: 1, SampledAt: now, OldestSampleAt: now, NewestSampleAt: now, Total: 1,
		Cells: []v1.DebugObserverCellDensity{{Cell: "main", Count: 1}},
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case v1.DebugObserversPath:
			_ = json.NewEncoder(w).Encode(v1.DebugObserverResult{
				InstanceID: "runtime", WorldID: "world", SpaceID: "space", Density: &fullSpace,
			})
		case v1.PlayerObserverDensityPath:
			_ = json.NewEncoder(w).Encode(v1.PlayerObserverDensity{
				ControlScope: v1.ControlScope{InstanceID: "runtime", WorldID: "world", SpaceID: "space"},
				OpenSessions: 1, Centers: fullSpace,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client, err := v1.NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	query := v1.DebugObserverQuery{World: "world", Space: "space", Density: true}
	if _, err := client.DebugObservers(ctx, query); err != nil {
		t.Fatalf("existing Debug density client no longer accepts a full report: %v", err)
	}
	if _, err := client.PlayerObserverDensity(ctx, "world", "space"); err != nil {
		t.Fatalf("existing Player density client no longer accepts a full report: %v", err)
	}
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -1, Y: -1}, Max: foundation.Vec2{X: 1, Y: 1}}
	query.Region = &bounds
	if _, err := client.DebugObservers(ctx, query); !errors.Is(err, v1.ErrUnavailable) {
		t.Fatalf("regional Debug query accepted a response for the full Space: %v", err)
	}
	if _, err := client.PlayerObserverDensityInRegion(ctx, "world", "space", bounds); !errors.Is(err, v1.ErrUnavailable) {
		t.Fatalf("regional Player query accepted a response for the full Space: %v", err)
	}
}

func TestObserverDensityRejectsRepeatedOrInvalidBoundsBeforeChoosingTheBackend(t *testing.T) {
	unexpected := func(*http.Request) (v1.Backend, error) {
		t.Error("request reached the Runtime backend")
		return nil, v1.ErrUnavailable
	}
	for _, endpoint := range []struct {
		path    string
		handler http.Handler
	}{
		{v1.DebugObserversPath + "?world=world&space=space&density=true", v1.DebugObserversHandler(unexpected)},
		{v1.PlayerObserverDensityPath + "?world=world&space=space", v1.PlayerObserverDensityHandler(unexpected)},
	} {
		for _, suffix := range []string{
			"&bounds=0,0,2,2&bounds=0,0,3,3",
			"&bounds=0,0,NaN,3",
			"&bounds=0,0,Inf,3",
			"&bounds=4,0,2,3",
		} {
			response := httptest.NewRecorder()
			endpoint.handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, endpoint.path+suffix, nil))
			if response.Code != http.StatusBadRequest {
				t.Fatalf("invalid request %s returned %d", endpoint.path+suffix, response.Code)
			}
		}
	}
}
