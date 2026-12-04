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
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/gateway"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestGatewayRecoversUnclaimedJoinAfterResponseLossAndRestart(t *testing.T) {
	c := startAuthorityCluster(t)
	management := authorityAddresses(t, 2)
	c.westProcess.stop()
	c.eastProcess.stop()
	c.westProcess = c.startWorkerAtStore("west-join-events", "west", c.store, "-management-listen", management[0])
	c.eastProcess = c.startWorkerAtStore("east-join-events", "east", c.store, "-management-listen", management[1])
	sources := make(map[foundation.NodeID]*v1.Client, len(management))
	for i, node := range []foundation.NodeID{"west", "east"} {
		source, err := v1.NewClient("http://"+management[i], c.client)
		if err != nil {
			t.Fatal(err)
		}
		sources[node] = source
	}
	readLifecycle := func(ctx context.Context, worker foundation.NodeID, id foundation.EntityID) ([]v1.Event, error) {
		page, err := sources[worker].Events(ctx, v1.EventQuery{
			World: c.config.World, Space: c.config.Space, Worker: worker, Entity: id,
		})
		if err != nil {
			return nil, err
		}
		if len(page.Gap) != 0 || page.More {
			return nil, fmt.Errorf("incomplete native lifecycle for %s/%d: %+v", worker, id, page)
		}
		var result []v1.Event
		var sequence uint64
		for _, event := range page.Events {
			switch event.Type {
			case "entity.created", "entity.deleted", "timer.scheduled", "timer.cancelled", "timer.fired":
				if event.EventOrigin != v1.NativeRuntimeEvent || event.EntityID != id || event.WorkerID != worker ||
					event.Sequence <= sequence || event.SourceGeneration == "" || event.SourceGeneration != page.Next.Generation ||
					event.Timestamp.IsZero() || event.Timestamp.After(page.CollectedAt) {
					return nil, fmt.Errorf("invalid join lifecycle event %+v", event)
				}
				result = append(result, event)
				sequence = event.Sequence
			}
		}
		return result, nil
	}
	assertLifecycle := func(events []v1.Event, revision int64, deadline time.Time, want ...string) {
		t.Helper()
		actual := make([]string, 0, len(events))
		for _, event := range events {
			actual = append(actual, event.Type)
			payload, ok := event.Payload.(map[string]any)
			if !ok || payload["revision"] != strconv.FormatInt(revision, 10) || event.CommandID != "" {
				t.Fatalf("join lifecycle disagrees with its canonical revision %d: %+v", revision, event)
			}
			if event.TimerID != "" {
				stamp, _ := payload["deadline"].(string)
				parsed, err := time.Parse(time.RFC3339Nano, stamp)
				if err != nil || !parsed.Equal(deadline) || event.TimerID != "expire" || payload["group"] != "_system/join" {
					t.Fatalf("join timer identity or deadline changed: %+v", event)
				}
			}
		}
		if !slices.Equal(actual, want) {
			t.Fatalf("native lifecycle at revision %d: got %v, want %v", revision, actual, want)
		}
	}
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
	var initial []v1.Event
	waitFor(t, c.ctx, "native creation and join expiry scheduling after lost Gateway reply", func(ctx context.Context) error {
		var err error
		initial, err = readLifecycle(ctx, "east", id)
		if err == nil && len(initial) < 2 {
			return fmt.Errorf("only %d initial lifecycle records available", len(initial))
		}
		return err
	})
	assertLifecycle(initial, records[0].Revision, deadline, "entity.created", "timer.scheduled")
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
	claimRecord := failoverRecord(t, c.ctx, store, id)
	afterClaim, err := readLifecycle(c.ctx, "east", id)
	if err != nil {
		t.Fatal(err)
	}
	if len(afterClaim) != len(initial)+1 {
		t.Fatalf("claim or reserve replay changed lifecycle: %+v", afterClaim)
	}
	assertLifecycle(afterClaim[:len(initial)], records[0].Revision, deadline, "entity.created", "timer.scheduled")
	assertLifecycle(afterClaim[len(initial):], claimRecord.Revision, deadline, "timer.cancelled")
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
	reserved := failoverRecord(t, c.ctx, store, unclaimed.Entity)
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

	expired := failoverRecord(t, c.ctx, store, unclaimed.Entity)
	var expiry []v1.Event
	waitFor(t, c.ctx, "native deletion and timer firing without a running Gateway", func(ctx context.Context) error {
		var err error
		expiry, err = readLifecycle(ctx, "west", unclaimed.Entity)
		if err == nil && len(expiry) < 4 {
			return fmt.Errorf("only %d expiry lifecycle records available", len(expiry))
		}
		return err
	})
	assertLifecycle(expiry[:2], reserved.Revision, unclaimed.Deadline, "entity.created", "timer.scheduled")
	assertLifecycle(expiry[2:], expired.Revision, unclaimed.Deadline, "entity.deleted", "timer.fired")
	if payload := expiry[3].Payload.(map[string]any); payload["outcome"] != "applied" ||
		expiry[3].Timestamp.Before(unclaimed.Deadline) {
		t.Fatalf("expiry firing did not carry the applied outcome and elapsed deadline: %+v", expiry[3])
	}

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
	claimedEvents, err := readLifecycle(c.ctx, "east", id)
	if err != nil || len(claimedEvents) != len(afterClaim) {
		t.Fatalf("expired deadline or replay emitted events for the claimed player: %+v %v", claimedEvents, err)
	}
	expiredEvents, err := readLifecycle(c.ctx, "west", unclaimed.Entity)
	if err != nil || len(expiredEvents) != len(expiry) {
		t.Fatalf("expired reservation replay emitted new lifecycle events: %+v %v", expiredEvents, err)
	}
	t.Logf("native reservation revisions east=%d claimed=%d west=%d expired=%d; both timer branches match stored deadlines",
		records[0].Revision, claimRecord.Revision, reserved.Revision, expired.Revision)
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
