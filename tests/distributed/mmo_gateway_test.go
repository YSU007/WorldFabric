package distributed_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/gateway"
	"distributed_world_engine/protocol/mesh"
)

func buildGateway(t *testing.T, c *authorityCluster) string {
	t.Helper()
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
	return binary
}

func TestMMOGatewaySessionSurvivesRealWorkerHandoff(t *testing.T) {
	c := startAuthorityCluster(t)
	binary := buildGateway(t, c)
	addresses := authorityAddresses(t, 2)
	address, opsEndpoint := addresses[0], "http://"+addresses[1]
	endpoint := "http://" + address
	tracedRequests := make(chan string, 8)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/traces" || r.Header.Get("Content-Type") != "application/json" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		payload, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		select {
		case tracedRequests <- string(payload):
		default:
		}
		_, _ = w.Write([]byte("{}"))
	}))
	t.Cleanup(collector.Close)
	const credential = "mmo-test-join-credential"
	process := startService(t, c.work, "gateway", binary, "-listen", address, "-mesh", c.configPath,
		"-worlds", c.west+","+c.east, "-join-token", credential, "-npc=false",
		"-max-sessions", "1", "-session-idle-ttl", "6s", "-ops-listen", addresses[1], "-otlp-traces", collector.URL+"/v1/traces")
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
	waitFor(t, c.ctx, "gateway metrics and session gauge", func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, opsEndpoint+"/metrics", nil)
		if err != nil {
			return err
		}
		response, err := c.client.Do(req)
		if err != nil {
			return err
		}
		defer response.Body.Close()
		metrics, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
		if err != nil {
			return err
		}
		text := string(metrics)
		if response.StatusCode != http.StatusOK || !strings.Contains(text, "dwe_gateway_sessions 1") ||
			!strings.Contains(text, "dwe_http_requests_total") || !strings.Contains(text, "/v1/join") ||
			strings.Contains(text, credential) || strings.Contains(text, session.Token) {
			return fmt.Errorf("missing or unsafe gateway metric output")
		}
		return nil
	})
	waitFor(t, c.ctx, "gateway OTLP trace delivered", func(context.Context) error {
		select {
		case payload := <-tracedRequests:
			if strings.Contains(payload, credential) || strings.Contains(payload, session.Token) {
				t.Fatal("credential appeared in exported trace")
			}
			if strings.Contains(payload, "traceId") && strings.Contains(payload, "gatewayd") &&
				strings.Contains(payload, "/v1/join") {
				return nil
			}
		default:
		}
		return fmt.Errorf("waiting for authenticated request span")
	})

	_, store := failoverStore(t, c.config, []string{c.store})
	waitFor(t, c.ctx, "idle session deleted by the post-handoff authority", func(ctx context.Context) error {
		record, err := store.GetActive(ctx, session.Entity)
		if err != nil {
			return err
		}
		if !record.Deleted || record.Authority != end {
			return fmt.Errorf("waiting for original entity tombstone at the target: %+v", record.Authority)
		}
		return nil
	})
	if err := mesh.Call(c.ctx, c.client, endpoint, "/v1/input", session.Token, input, nil); !httpStatus(err, http.StatusUnauthorized) {
		t.Fatalf("expired token authorized a request: %v", err)
	}
	var replacement gateway.JoinResponse
	waitFor(t, c.ctx, "confirmed session cleanup frees the only slot", func(ctx context.Context) error {
		return mesh.Call(ctx, c.client, endpoint, "/v1/join", credential,
			profile.JoinRequest{Name: "replacement", Position: foundation.Vec2{X: 2}}, &replacement)
	})
	if replacement.Token == "" || replacement.Token == session.Token || replacement.Entity <= session.Entity {
		t.Fatalf("replacement session = %+v", replacement)
	}
	removals := 0
	if _, err := store.ReplayJournal(c.ctx, 0, func(entry authority.JournalEntry) error {
		if entry.Entity == session.Entity && entry.Effect != nil && entry.Effect.Kind == entity.Despawn {
			removals++
		}
		return nil
	}); err != nil || removals != 1 {
		t.Fatalf("expired player has %d removal receipts: %v", removals, err)
	}

}
