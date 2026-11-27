package distributed_test

import (
	"context"
	"fmt"
	"net/http"
	"os/exec"
	"path/filepath"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/gateway"
	"distributed_world_engine/protocol/mesh"
)

func TestMMOGatewaySessionSurvivesRealWorkerHandoff(t *testing.T) {
	c := startAuthorityCluster(t)
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	binary := filepath.Join(c.work, "gatewayd")
	build := exec.CommandContext(c.ctx, "go", "build", "-o", binary, "./cmd/gatewayd")
	build.Dir = root
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build gateway: %v\n%s", err, out)
	}
	address := authorityAddresses(t, 1)[0]
	endpoint := "http://" + address
	const credential = "mmo-test-join-credential"
	process := startService(t, c.work, "gateway", binary, "-listen", address, "-mesh", c.configPath,
		"-worlds", c.west+","+c.east, "-join-token", credential, "-npc=false")
	waitHealthy(t, c.ctx, "gateway", c.client, endpoint, process)

	var session struct {
		Token  string              `json:"token"`
		Entity foundation.EntityID `json:"entity"`
	}
	join := profile.JoinRequest{Name: "pilot", Position: foundation.Vec2{X: -1}}
	if err := mesh.Call(c.ctx, c.client, endpoint, "/v1/join", credential, join, &session); err != nil {
		t.Fatal(err)
	}
	if session.Token == "" || session.Entity == 0 {
		t.Fatalf("invalid gateway session %+v", session)
	}
	start := c.awaitCommand(c.east, moveRequest("probe-west-before-mmo-move", session.Entity, -1))
	requireAuthority(t, start, session.Entity, "west", 1)
	if err := mesh.Call(c.ctx, c.client, endpoint, "/v1/input", credential,
		profile.InputRequest{ID: "invalid-session", Velocity: foundation.Vec2{X: 4}}, nil); !httpStatus(err, http.StatusUnauthorized) {
		t.Fatalf("join credential accepted for player input: %v", err)
	}

	var ack uint64
	waitPosition := func(need func(float64) bool) {
		t.Helper()
		waitFor(t, c.ctx, "MMO gateway position", func(ctx context.Context) error {
			var observation gateway.ObserveResponse
			err := mesh.Call(ctx, c.client, endpoint, "/v1/observe", session.Token,
				map[string]any{"ack": ack}, &observation)
			if err != nil {
				return err
			}
			if observation.Reliable != nil {
				ack = observation.Reliable.Sequence
			}
			for _, position := range observation.Positions {
				if position.Entity == session.Entity && need(position.Position.X) {
					return nil
				}
			}
			return fmt.Errorf("player not yet at requested position")
		})
	}
	waitPosition(func(x float64) bool { return x == -1 })
	input := profile.InputRequest{ID: "walk-east", Velocity: foundation.Vec2{X: 4}}
	if err := mesh.Call(c.ctx, c.client, endpoint, "/v1/input", session.Token, input, nil); err != nil {
		t.Fatal(err)
	}
	waitPosition(func(x float64) bool { return x > 0 })
	if err := mesh.Call(c.ctx, c.client, endpoint, "/v1/input", session.Token,
		profile.InputRequest{ID: "hold-position"}, nil); err != nil {
		t.Fatal(err)
	}
	end := c.awaitCommand(c.west, mesh.CommandRequest{ID: "probe-east-after-mmo-move",
		Command: entity.Command{Target: session.Entity, Kind: entity.SetVelocity}})
	requireAuthority(t, end, session.Entity, "east", start.Epoch+1)
	c.westProcess.stop()
	if err := mesh.Call(c.ctx, c.client, endpoint, "/v1/input", session.Token,
		profile.InputRequest{ID: "still-bound"}, nil); err != nil {
		t.Fatalf("existing session failed after old worker exit: %v", err)
	}
}
