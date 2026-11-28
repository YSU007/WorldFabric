package distributed_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeGuardedVelocityUsesAcknowledgedMotionProof(t *testing.T) {
	c := startAuthorityCluster(t, func(cfg *mesh.Config) {
		cfg.SimulationMode = simulation.Hybrid
		cfg.TickInterval = 500 * time.Millisecond
		cfg.ScopedWorkIndex = true
		cfg.RevisionedWorkIndex = true
		cfg.DurableMotionAckVelocity = true
	})
	ops := authorityAddresses(t, 1)[0]
	c.westProcess.stop()
	c.westProcess = c.startWorkerAtStore("west-motion-proof", "west", c.store, "-ops-listen", ops)
	var spawned mesh.Authority
	spec := entity.Spec{Kind: "player", Position: foundation.Vec2{X: -14}, Velocity: foundation.Vec2{X: 1},
		Components: map[string]entity.Component{"hp": {Public: true, Data: []byte("10")}, "private": {Data: []byte("keep")}},
	}
	if err := c.call(c.ctx, c.west, "/v1/spawn", spec, &spawned); err != nil {
		t.Fatal(err)
	}
	requireAuthority(t, spawned, spawned.Entity, "west", 1)
	store := geometryAuthorityStore(c)
	before := failoverRecord(t, c.ctx, store, spawned.Entity)
	var moved authority.Record
	waitFor(t, c.ctx, "first native motion acknowledgement", func(ctx context.Context) error {
		var err error
		moved, err = store.GetActive(ctx, spawned.Entity)
		if err != nil {
			return err
		}
		if moved.State.Position.X == before.State.Position.X {
			return fmt.Errorf("no new canonical position")
		}
		return nil
	})
	request := mesh.GuardedVelocityRequest{
		CommandRequest: mesh.CommandRequest{ID: "after-canonical-motion", Command: entity.Command{
			Target: spawned.Entity, Kind: entity.SetVelocity, ExpectedViewVersion: moved.State.ViewVersion,
		}},
		Condition: entity.PublicUintCondition{Kind: "player", Key: "hp", NonZero: true},
	}
	for i := 0; i < 2; i++ {
		var got mesh.Authority
		err := mesh.Call(c.ctx, c.client, c.west, mesh.GuardedVelocityPath, c.config.Secret, request, &got)
		if err != nil || got != spawned {
			t.Fatalf("guarded request %d did not preserve authority: %v, %v", i, got, err)
		}
	}
	hits, err := nativeGuardedMotionHits(c.ctx, c.client, "http://"+ops)
	if err != nil || hits != 1 {
		t.Fatalf("native acknowledged motion hits=%d, err=%v", hits, err)
	}
	last := failoverRecord(t, c.ctx, store, spawned.Entity)
	if last.Authority != moved.Authority || last.Fencing != moved.Fencing ||
		last.State.Position != moved.State.Position || last.State.ViewVersion != moved.State.ViewVersion ||
		last.State.Version != moved.State.Version+1 || last.State.Velocity != (foundation.Vec2{}) ||
		string(last.State.Components["private"].Data) != "keep" {
		t.Fatal("native guarded stop did not preserve the canonical state and fence")
	}
	receipts := gatewayInputReceipts(t, c.ctx, store, spawned.Entity)
	if len(receipts) != 1 {
		t.Fatalf("expected one guarded stop receipt after replay, got %d", len(receipts))
	}
	for _, receipt := range receipts {
		if receipt.Version != last.State.Version || receipt.ViewVersion != last.State.ViewVersion || receipt.Epoch != spawned.Epoch {
			t.Fatal("native receipt did not match canonical state and epoch")
		}
	}
	t.Logf("guarded stop hit acknowledged motion proof once, preserving canonical fence and one replayable native receipt")
}

func nativeGuardedMotionHits(ctx context.Context, client *http.Client, endpoint string) (uint64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/metrics", nil)
	if err != nil {
		return 0, err
	}
	response, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("metrics HTTP %d", response.StatusCode)
	}
	scan := bufio.NewScanner(io.LimitReader(response.Body, 1<<20))
	for scan.Scan() {
		if fields := strings.Fields(scan.Text()); len(fields) == 2 &&
			fields[0] == `dwe_world_motion_ack_velocity_total{outcome="hit"}` {
			return strconv.ParseUint(fields[1], 10, 64)
		}
	}
	if err := scan.Err(); err != nil {
		return 0, err
	}
	return 0, fmt.Errorf("guarded motion proof counter missing")
}
