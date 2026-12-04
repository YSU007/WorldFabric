package distributed_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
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
	v1 "distributed_world_engine/management/v1"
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

func TestNativeGuardedTickPublishesLifecycleAndReceipt(t *testing.T) {
	c := startAuthorityCluster(t, func(cfg *mesh.Config) {
		cfg.SimulationMode = simulation.FixedTick
		cfg.TickInterval = 150 * time.Millisecond
		cfg.DurableStickyOwnership = true
		cfg.ScopedWorkIndex = true
		cfg.RevisionedWorkIndex = true
		cfg.StickyMotionPages = true
		cfg.StickyMotionMarkerDelta = true
		cfg.StickyMotionPageGuards = true
		cfg.StickyMotionTickVelocity = true
	})
	management := authorityAddresses(t, 1)[0]
	c.westProcess.stop()
	c.westProcess = c.startWorkerAtStore("west-guarded-tick-lifecycle", "west", c.store,
		"-management-listen", management, "-management-traces")
	var spawned mesh.Authority
	if err := c.call(c.ctx, c.west, "/v1/spawn", entity.Spec{Kind: "player", Position: foundation.Vec2{X: -14},
		Velocity: foundation.Vec2{X: 1}, Components: map[string]entity.Component{"hp": {Public: true, Data: []byte("10")}}}, &spawned); err != nil {
		t.Fatal(err)
	}
	api, err := v1.NewClient("http://"+management, c.client)
	if err != nil {
		t.Fatal(err)
	}
	const acceptedID, rejectedID = "native-guarded-tick-confirmed", "native-guarded-tick-rejected"
	guarded := mesh.GuardedVelocityRequest{
		CommandRequest: mesh.CommandRequest{ID: acceptedID, Command: entity.Command{Target: spawned.Entity,
			Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2}}},
		Condition: entity.PublicUintCondition{Kind: "player", Key: "hp", NonZero: true},
	}
	const traceID = "0123456789abcdef0123456789abcdef"
	call := func(request mesh.GuardedVelocityRequest, status int) {
		t.Helper()
		body, err := json.Marshal(request)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequestWithContext(c.ctx, http.MethodPost, c.west+mesh.GuardedVelocityPath, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+c.config.Secret)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Traceparent", "00-"+traceID+"-fedcba9876543210-01")
		resp, err := c.client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != status {
			content, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			t.Fatalf("guarded command %s got %d: %s", request.ID, resp.StatusCode, content)
		}
	}
	call(guarded, http.StatusOK)
	call(guarded, http.StatusOK)
	guarded.ID = rejectedID
	guarded.Condition.Key = "missing"
	call(guarded, http.StatusConflict)

	receipt, err := api.Receipt(c.ctx, c.config.World, c.config.Space, spawned.Entity, acceptedID)
	if err != nil {
		t.Fatal(err)
	}
	lookup := func(id string) map[string][]v1.Event {
		t.Helper()
		page, err := api.Events(c.ctx, v1.EventQuery{
			World: c.config.World, Space: c.config.Space, Worker: "west", Entity: spawned.Entity, CommandID: id,
		})
		if err != nil {
			t.Fatal(err)
		}
		out := make(map[string][]v1.Event)
		for _, event := range page.Events {
			if event.EventOrigin != v1.NativeRuntimeEvent || event.TraceID != traceID || event.EntityID != spawned.Entity ||
				event.CommandID != id || event.SourceID != "west" {
				t.Fatalf("command event source or trace was unexpected: %+v", event)
			}
			out[event.Type] = append(out[event.Type], event)
		}
		return out
	}
	applied := lookup(acceptedID)
	if len(applied["command.accepted"]) != 2 || len(applied["command.committed"]) != 1 ||
		len(applied["command.replayed"]) != 1 || len(applied["command.rejected"]) != 0 {
		t.Fatalf("incomplete acknowledged and replayed lifecycle: %+v", applied)
	}
	event := applied["command.committed"][0]
	payload, ok := event.Payload.(map[string]any)
	if !ok || payload["reason"] != "guarded_tick_receipt_confirmed" || event.StateVersion != receipt.Version ||
		event.Epoch != receipt.Epoch || payload["revision"] != strconv.FormatInt(receipt.Revision, 10) {
		t.Fatalf("acknowledged guarded Tick event and durable receipt do not match: %+v, %+v", event, receipt)
	}
	rejected := lookup(rejectedID)
	if len(rejected["command.accepted"]) != 1 || len(rejected["command.rejected"]) != 1 || len(rejected["command.committed"]) != 0 {
		t.Fatalf("unexpected rejected guarded lifecycle: %+v", rejected)
	}
	report, err := api.Trace(c.ctx, v1.TraceQuery{World: c.config.World, Space: c.config.Space, TraceID: traceID, Worker: "west"})
	if err != nil || len(report.Spans) == 0 {
		t.Fatalf("the acknowledged input trace was not retained: %+v, %v", report, err)
	}
	t.Logf("guarded Tick receipt revision %d, state version %d, one commit, one replay, one rejection", receipt.Revision, receipt.Version)
}
