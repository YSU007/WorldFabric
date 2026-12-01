package profilemesh

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/protocol/mesh"
)

func TestPlanUsesHintAndPreservesExactIntentDuringFallback(t *testing.T) {
	plan := simulation.Plan{
		ID:    "stable-march",
		Group: "route",
		Command: entity.Command{
			Target: 9, Kind: entity.MoveAndSetComponent, ExpectedViewVersion: 1,
			Key: "route", Component: entity.Component{Public: true, Data: []byte("departed")},
		},
		Timers: []simulation.TimedCommand{{
			At:      time.Date(2026, 3, 2, 14, 2, 3, 4, time.UTC),
			Command: entity.Command{Target: 9, Kind: entity.Move, Vector: foundation.Vec2{X: 4}},
		}},
	}
	if err := plan.Validate(); err != nil {
		t.Fatal(err)
	}
	want, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	check := func(r *http.Request) {
		t.Helper()
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != string(want) || r.URL.Path != "/v3/plan" ||
			r.Header.Get("Authorization") != "Bearer trusted" {
			t.Errorf("unexpected plan request %s: %s, %v", r.URL.Path, body, err)
		}
	}
	var preferredCalls, primaryCalls atomic.Int32
	preferred := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == mesh.ProfileEntityPath {
			w.Header().Set(mesh.OwnerEndpointHintHeader, "http://"+r.Host)
			mesh.WriteJSON(w, http.StatusOK, entity.View{ID: plan.Command.Target, Kind: "troop", Version: 1})
			return
		}
		check(r)
		switch preferredCalls.Add(1) {
		case 1:
			mesh.WriteJSON(w, http.StatusOK, mesh.Empty{})
		case 2:
			mesh.WriteError(w, http.StatusConflict, "stale_authority", "test route changed")
		default:
			mesh.WriteError(w, http.StatusConflict, "operation_conflict", "test plan replay conflict")
		}
	}))
	defer preferred.Close()
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == mesh.ProfileEntityPath {
			w.Header().Set(mesh.OwnerEndpointHintHeader, preferred.URL)
			mesh.WriteJSON(w, http.StatusOK, entity.View{ID: plan.Command.Target, Kind: "troop", Version: 1})
			return
		}
		check(r)
		primaryCalls.Add(1)
		if preferredCalls.Load() != 2 {
			t.Error("primary was called outside the stale-route fallback")
		}
		mesh.WriteJSON(w, http.StatusOK, mesh.Empty{})
	}))
	defer primary.Close()
	runtime, err := New(mesh.Config{Secret: "peer", ClientToken: "trusted"}, []string{primary.URL, preferred.URL}, primary.Client())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for range 2 {
		if _, err := runtime.View(ctx, plan.Command.Target); err != nil {
			t.Fatal(err)
		}
		if err := runtime.SubmitPlan(ctx, plan); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := runtime.View(ctx, plan.Command.Target); err != nil {
		t.Fatal(err)
	}
	if err := runtime.SubmitPlan(ctx, plan); !errors.Is(err, profile.ErrConflict) {
		t.Fatalf("plan collision = %v", err)
	}
	if preferredCalls.Load() != 3 || primaryCalls.Load() != 1 {
		t.Fatalf("used %d preferred and %d primary plan calls", preferredCalls.Load(), primaryCalls.Load())
	}
}
