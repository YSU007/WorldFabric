package distributed_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/gateway"
	"distributed_world_engine/protocol/mesh"
)

func TestGatewayRecoversUnclaimedJoinAfterResponseLossAndRestart(t *testing.T) {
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
	t.Setenv("DWE_JOIN_RECOVERY_SECRET", strings.Repeat("97", 32))
	address := authorityAddresses(t, 1)[0]
	endpoint := "http://" + address
	const joinToken = "authorized-pending-join"
	start := func(name string) *serviceProcess {
		process := startService(t, c.work, name, binary, "-listen", address, "-mesh", c.configPath,
			"-worlds", c.west+","+c.east, "-join-token", joinToken, "-join-reserve-ttl", "5s", "-max-sessions", "2")
		waitHealthy(t, c.ctx, name, c.client, endpoint, process)
		return process
	}
	first := start("gateway-first")
	relay := startReadyProxy(t, endpoint)
	_, store := failoverStore(t, c.config, []string{c.store})
	key := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{3}, 32))
	join := profile.JoinRequest{Name: "pilot", Position: foundation.Vec2{X: 2}}
	relay.dropNextSpawn.Store(true)
	if _, err := callPendingGateway(t, c.ctx, c.client, relay.endpoint, joinToken, key, join); err == nil || relay.spawnDrops.Load() != 1 {
		t.Fatalf("expected a committed reservation whose Gateway response was lost: drops=%d err=%v", relay.spawnDrops.Load(), err)
	}
	records, err := store.List(c.ctx)
	if err != nil || len(records) != 1 || len(records[0].Timers) != 1 {
		t.Fatalf("initial durable reservation: records=%d err=%v", len(records), err)
	}
	id, deadline := records[0].Authority.Entity, records[0].Timers[0].At
	first.stop()

	second := start("gateway-second")
	recovered, err := callPendingGateway(t, c.ctx, c.client, endpoint, joinToken, key, join)
	if err != nil || recovered.Entity != id || !recovered.Deadline.Equal(deadline) || !recovered.ClaimRequired || recovered.Token == "" {
		t.Fatalf("unexpected restored reservation: entity=%d deadline=%s claim=%v err=%v",
			recovered.Entity, recovered.Deadline, recovered.ClaimRequired, err)
	}
	input := profile.InputRequest{ID: "first", Velocity: foundation.Vec2{X: 1}}
	if err := mesh.Call(c.ctx, c.client, endpoint, "/v1/input", recovered.Token, input, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("unclaimed bearer accepted for input: %v", err)
	}
	if err := mesh.Call(c.ctx, c.client, endpoint, "/v2/claim", recovered.Token, mesh.Empty{}, nil); err != nil {
		t.Fatalf("claim after Gateway replacement: %v", err)
	}
	if err := mesh.Call(c.ctx, c.client, endpoint, "/v1/input", recovered.Token, input, nil); err != nil {
		t.Fatalf("input after claim: %v", err)
	}
	claimed := failoverRecord(t, c.ctx, store, id)
	if claimed.Deleted || len(claimed.Timers) != 0 || claimed.State.Velocity.X != 1 {
		t.Fatal("exact claim and input were not durably visible")
	}
	replayed, err := callPendingGateway(t, c.ctx, c.client, endpoint, joinToken, key, join)
	if err != nil || replayed.Entity != id || replayed.Token != recovered.Token || replayed.ClaimRequired {
		t.Fatalf("same Gateway claim replay: entity=%d claim=%v err=%v", replayed.Entity, replayed.ClaimRequired, err)
	}

	other := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{5}, 32))
	unclaimed, err := callPendingGateway(t, c.ctx, c.client, endpoint, joinToken, other,
		profile.JoinRequest{Name: "never connected", Position: foundation.Vec2{X: -2}})
	if err != nil || unclaimed.Entity == 0 || unclaimed.Entity == id || !unclaimed.ClaimRequired {
		t.Fatalf("second reservation: entity=%d claim=%v err=%v", unclaimed.Entity, unclaimed.ClaimRequired, err)
	}
	second.stop()
	waitFor(t, c.ctx, "unclaimed entity expires without any Gateway", func(ctx context.Context) error {
		row, err := store.Get(ctx, unclaimed.Entity)
		if err != nil {
			return err
		}
		if !row.Deleted || len(row.Timers) != 0 {
			return fmt.Errorf("unclaimed entity is still active")
		}
		return nil
	})

	start("gateway-third")
	_, err = callPendingGateway(t, c.ctx, c.client, endpoint, joinToken, key, join)
	if !httpStatus(err, http.StatusConflict) {
		t.Fatalf("restarted Gateway unexpectedly acquired an existing claimed session: %v", err)
	}
	_, err = callPendingGateway(t, c.ctx, c.client, endpoint, joinToken, other,
		profile.JoinRequest{Name: "never connected", Position: foundation.Vec2{X: -2}})
	if !httpStatus(err, http.StatusGone) {
		t.Fatalf("expired reservation can be recreated: %v", err)
	}
	final, err := store.Get(c.ctx, id)
	if err != nil || final.Deleted || final.State.Kind != "player" {
		t.Fatalf("expired reservation changed the claimed player: %v", err)
	}
}

func callPendingGateway(t *testing.T, ctx context.Context, client *http.Client, endpoint, credential, recoveryKey string,
	input profile.JoinRequest,
) (gateway.PendingJoinResponse, error) {
	t.Helper()
	raw, err := json.Marshal(input)
	if err != nil {
		return gateway.PendingJoinResponse{}, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/v2/join", bytes.NewReader(raw))
	if err != nil {
		return gateway.PendingJoinResponse{}, err
	}
	request.Header.Set("Authorization", "Bearer "+credential)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set(gateway.JoinRecoveryKeyHeader, recoveryKey)
	response, err := client.Do(request)
	if err != nil {
		return gateway.PendingJoinResponse{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return gateway.PendingJoinResponse{}, &mesh.HTTPError{Status: response.StatusCode}
	}
	var output gateway.PendingJoinResponse
	err = json.NewDecoder(response.Body).Decode(&output)
	return output, err
}
