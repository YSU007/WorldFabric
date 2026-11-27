package distributed_test

import (
	"errors"
	"net/http"
	"sync/atomic"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/protocol/mesh"
)

type guardedInputTransport struct {
	http.RoundTripper
	afterResponse func(*http.Request, *http.Response) error
}

func (t guardedInputTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := t.RoundTripper.RoundTrip(request)
	if err != nil {
		return nil, err
	}
	if err := t.afterResponse(request, response); err != nil {
		response.Body.Close()
		return nil, err
	}
	return response, nil
}

func TestGuardedProfileAdmissionAcrossHandoffWithOneIngress(t *testing.T) {
	ha := startHACluster(t)
	store := ha.authorityStore()
	ingress := *ha.client
	var armDefeat atomic.Bool
	var relayCalls atomic.Int32
	var player foundation.EntityID
	ingress.Transport = guardedInputTransport{
		RoundTripper: ha.client.Transport,
		afterResponse: func(request *http.Request, response *http.Response) error {
			if request.URL.Path == mesh.RoutedGuardedVelocityPath {
				relayCalls.Add(1)
			}
			if request.URL.Path == mesh.ProfileEntityPath && response.StatusCode == http.StatusOK && armDefeat.CompareAndSwap(true, false) {
				// The response was sent before this committed health change.
				// The retained Gateway session must evaluate its guard at the new owner.
				_, err := ha.command(request.Context(), ha.east, haCommand(player, "relay-defeat", mmo.HealthKey, "0"))
				return err
			}
			return nil
		},
	}
	runtime, err := profilemesh.New(ha.config, []string{ha.west}, &ingress)
	if err != nil {
		t.Fatal(err)
	}
	game, err := mmo.New(runtime, mmo.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	player, err = game.Join(ha.ctx, profile.JoinRequest{Name: "relay-player", Position: foundation.Vec2{X: -4}})
	if err != nil {
		t.Fatal(err)
	}
	if err := game.Input(ha.ctx, player, profile.InputRequest{ID: "warm-west"}); err != nil {
		t.Fatal(err)
	}

	moved := ha.awaitCommand(ha.west, moveRequest("migrate-relay-player", player, 4))
	if moved.Node != "east" {
		t.Fatalf("fixture did not move the player to an unlisted owner: %+v", moved)
	}
	before := failoverRecord(t, ha.ctx, store, player)
	armDefeat.Store(true)
	input := profile.InputRequest{ID: "rejected-after-handoff", Velocity: foundation.Vec2{X: 2}}
	if err := game.Input(ha.ctx, player, input); !errors.Is(err, mmo.ErrDefeated) {
		t.Fatalf("movement was accepted or lost its business error after defeat: %v", err)
	}
	after := failoverRecord(t, ha.ctx, store, player)
	if armDefeat.Load() || relayCalls.Load() != 1 || after.Authority != before.Authority ||
		after.State.Version != before.State.Version+1 || after.State.Position != before.State.Position ||
		after.State.Velocity != before.State.Velocity || string(after.State.Components[mmo.HealthKey].Data) != "0" {
		t.Fatalf("unexpected state after the routed admission: after=%+v relays=%d", after.State, relayCalls.Load())
	}
}
