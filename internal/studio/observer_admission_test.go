package studio

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario/standard"
)

func TestSandboxObserverWritesShareBoundedAdmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()

	runner := standard.New(ctx)
	t.Cleanup(func() { runner.Stop() })
	state, err := runner.Load(ctx, "mmo-seamless")
	if err != nil {
		t.Fatal(err)
	}
	_, runtime := runner.Active()
	caps, err := runtime.Capabilities(ctx)
	if err != nil {
		t.Fatal(err)
	}
	service := httptest.NewServer(New(ctx, nil, runner, time.Second).Handler(http.NotFoundHandler()))
	defer service.Close()
	scope := url.Values{"world": {string(caps.WorldID)}, "space": {string(caps.Spaces[0].ID)}, "instance": {caps.InstanceID}}.Encode()
	post := func(path string, command any, want int, output any) {
		t.Helper()
		payload, err := json.Marshal(command)
		if err != nil {
			t.Fatal(err)
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, service.URL+path+"/control?"+scope, bytes.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Origin", service.URL)
		request.Header.Set("Content-Type", "application/json")
		response, err := service.Client().Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		if response.StatusCode != want {
			t.Fatalf("%s command %+v returned %d, want %d", path, command, response.StatusCode, want)
		}
		if output != nil {
			if err := json.NewDecoder(response.Body).Decode(output); err != nil {
				t.Fatal(err)
			}
		}
	}
	initialPlayer, err := runtime.(v1.PlayerObserverReader).PlayerObserver(ctx, caps.WorldID, caps.Spaces[0].ID, state.Actor)
	if err != nil {
		t.Fatal(err)
	}
	config := v1.DebugObserverConfiguration{Shape: "circle", Radius: 4, MaxEntities: 8, Enabled: true}
	create := v1.DebugObserverCommand{Action: v1.ObserverCreate, RequestID: "bounded-observer", Position: &foundation.Vec2{}, Configuration: &config}
	var debug v1.DebugObserverReceipt

	playerRevision := initialPlayer.Configuration.Revision
	configurePlayer := func(radius float64, status int) {
		t.Helper()
		command := v1.PlayerObserverCommand{Action: v1.ObserverConfigure, Entity: state.Actor, ExpectedRevision: playerRevision,
			Override: &profile.PlayerAOIOverride{Radius: &radius}}
		var out v1.PlayerObserver
		if status == http.StatusOK {
			post(playerObserverPath, command, status, &out)
			if out.Configuration.Revision != playerRevision+1 {
				t.Fatalf("actual Profile did not take the accepted revision: %+v", out.Configuration)
			}
			playerRevision++
			return
		}
		post(playerObserverPath, command, status, nil)
	}
	started := time.Now()
	post(debugObserversPath, create, http.StatusOK, &debug)
	for update := range 11 {
		configurePlayer(2+float64(update%2), http.StatusOK)
	}
	configurePlayer(5, http.StatusTooManyRequests)
	remove := v1.DebugObserverCommand{Action: v1.ObserverRemove, ID: debug.ID, ExpectedRevision: debug.Observer.Revision}
	post(debugObserversPath, remove, http.StatusTooManyRequests, nil)
	player, err := runtime.(v1.PlayerObserverReader).PlayerObserver(ctx, caps.WorldID, caps.Spaces[0].ID, state.Actor)
	if err != nil || player.Configuration.Revision != playerRevision || player.Configuration.Effective.Radius != 2 {
		t.Fatalf("throttled change reached the actual Profile: %+v / %v", player, err)
	}
	lease, err := runtime.(v1.DebugObserverReader).DebugObservers(ctx, v1.DebugObserverQuery{World: caps.WorldID, Space: caps.Spaces[0].ID, Observer: debug.ID})
	if err != nil || lease.Observer == nil || lease.Observer.Revision != debug.Observer.Revision {
		t.Fatalf("throttled removal reached the actual Runtime: %+v / %v", lease, err)
	}
	reset := time.NewTimer(time.Until(started.Add(1100 * time.Millisecond)))
	defer reset.Stop()
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-reset.C:
	}
	configurePlayer(5, http.StatusOK)
	post(debugObserversPath, remove, http.StatusOK, nil)
}
