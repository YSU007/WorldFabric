package distributed_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/gateway"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/protocol/mesh"
)

func TestGatewaySharesRetainedReplicaAcrossRealWorkers(t *testing.T) {
	c := startAuthorityCluster(t)
	addresses := authorityAddresses(t, 2)
	c.westProcess.stop()
	c.westProcess = c.startWorkerAtStore("west-observed", "west", c.store, "-ops-listen", addresses[1])
	const credential = "gateway-observed-region-fixture"
	endpoint := "http://" + addresses[0]
	process := startService(t, c.work, "gateway", buildGateway(t, c), "-listen", addresses[0],
		"-mesh", c.configPath, "-worlds", c.west+","+c.east, "-join-token", credential, "-retain-remote-regions")
	waitHealthy(t, c.ctx, "gateway", c.client, endpoint, process)

	target := c.spawn(c.east, mmo.KindNPC, 1)
	hidden := c.spawn(c.east, "not-visible-to-mmo", 1.5)
	var players [2]gateway.JoinResponse
	for i := range players {
		join := profile.JoinRequest{Name: fmt.Sprintf("observer-%d", i), Position: foundation.Vec2{X: -1}}
		if err := mesh.Call(c.ctx, c.client, endpoint, "/v1/join", credential, join, &players[i]); err != nil {
			t.Fatal(err)
		}
	}
	observe := func(player gateway.JoinResponse, visible bool) {
		t.Helper()
		waitFor(t, c.ctx, "gateway remote projection", func(ctx context.Context) error {
			var seen gateway.ObserveResponse
			if err := mesh.Call(ctx, c.client, endpoint, "/v1/observe", player.Token, gateway.ObserveRequest{}, &seen); err != nil {
				return err
			}
			for _, update := range seen.Positions {
				if update.Entity == hidden.Entity {
					t.Fatalf("unfiltered regional projection leaked entity %d", hidden.Entity)
				}
			}
			for _, update := range seen.Positions {
				if update.Entity == target.Entity && visible {
					return nil
				}
				if update.Entity == target.Entity && !visible {
					return fmt.Errorf("remote target still visible after observer moved away")
				}
			}
			if visible {
				return fmt.Errorf("remote target missing from %d visible positions", len(seen.Positions))
			}
			return nil
		})
	}
	assertRefs := func(regions, refs int) {
		t.Helper()
		waitFor(t, c.ctx, "ingress retained region metrics", func(ctx context.Context) error {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addresses[1]+"/metrics", nil)
			if err != nil {
				return err
			}
			resp, err := c.client.Do(req)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
			if err != nil {
				return err
			}
			lines := string(body)
			if resp.StatusCode != http.StatusOK ||
				!strings.Contains(lines, fmt.Sprintf("\ndwe_world_retained_regions %d\n", regions)) ||
				!strings.Contains(lines, fmt.Sprintf("\ndwe_world_retained_observer_refs %d\n", refs)) {
				return fmt.Errorf("expected retained regions/observer refs %d/%d", regions, refs)
			}
			for _, line := range strings.Split(lines, "\n") {
				if strings.HasPrefix(line, "dwe_world_retained_") {
					t.Log(line)
				}
			}
			return nil
		})
	}

	observe(players[0], true)
	observe(players[1], true)
	assertRefs(1, 2)
	c.awaitCommand(c.west, moveRequest("region-observer-left-boundary", players[0].Entity, -24))
	observe(players[0], false)
	assertRefs(1, 1)
	if err := mesh.Call(c.ctx, c.client, endpoint, "/v1/leave", players[1].Token, mesh.Empty{}, nil); err != nil {
		t.Fatal(err)
	}
	assertRefs(0, 0)
	t.Log("east replica visible over the gateway; west retained regions/references moved from 1/2 to 1/1 to 0/0")
}
