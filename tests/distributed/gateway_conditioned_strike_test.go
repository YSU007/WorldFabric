package distributed_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/gateway"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeGatewayConditionedStrikeAcrossWorkers(t *testing.T) {
	c := startAuthorityCluster(t)
	config := c.config
	config.StoreEndpoints = []string{c.store}
	content, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(c.work, "strict-gateway.json")
	if err := os.WriteFile(configPath, content, 0o600); err != nil {
		t.Fatal(err)
	}
	address := authorityAddresses(t, 1)[0]
	endpoint := "http://" + address
	const credential = "strict-gateway-join"
	gatewayProcess := startService(t, c.work, "strict-gateway", buildGateway(t, c),
		"-listen", address, "-mesh", configPath, "-worlds", c.west,
		"-join-token", credential, "-require-conditioned-strikes")
	waitHealthy(t, c.ctx, "strict-gateway", c.client, endpoint, gatewayProcess)

	join := func(name string, x float64) gateway.JoinResponse {
		t.Helper()
		var response gateway.JoinResponse
		err := mesh.Call(c.ctx, c.client, endpoint, "/v1/join", credential,
			profile.JoinRequest{Name: name, Position: foundation.Vec2{X: x}}, &response)
		if err != nil || response.Token == "" || response.Entity == 0 {
			t.Fatalf("join %s: entity %d, error %v", name, response.Entity, err)
		}
		return response
	}
	attacker, defender := join("attacker", -0.5), join("defender", 0.5)
	store := geometryAuthorityStore(c)
	initial := failoverRecord(t, c.ctx, store, defender.Entity)
	if source := failoverRecord(t, c.ctx, store, attacker.Entity); source.Authority.Node != "west" ||
		initial.Authority.Node != "east" {
		t.Fatalf("strike fixture has unexpected authority: source=%+v target=%+v", source.Authority, initial.Authority)
	}
	strike := profile.StrikeRequest{ID: "one-cross-worker-strike", Target: defender.Entity}
	if err := mesh.Call(c.ctx, c.client, endpoint, "/v1/strike", attacker.Token, strike, nil); err != nil {
		t.Fatal(err)
	}
	settled := failoverRecord(t, c.ctx, store, defender.Entity)
	if got := string(settled.State.Components[mmo.HealthKey].Data); got != "90" ||
		settled.State.Version != initial.State.Version+1 {
		t.Fatalf("conditional strike health/version = %s/%d, initial state version %d", got,
			settled.State.Version, initial.State.Version)
	}
	handoff := c.awaitCommand(c.west, moveRequest("attacker-crosses-after-strike", attacker.Entity, 1))
	requireAuthority(t, handoff, attacker.Entity, "east", 2)
	if err := mesh.Call(c.ctx, c.client, endpoint, "/v1/strike", attacker.Token, strike, nil); err != nil {
		t.Fatalf("original strike replay after handoff: %v", err)
	}
	after := failoverRecord(t, c.ctx, store, defender.Entity)
	if after.Revision != settled.Revision {
		t.Fatalf("strike replay changed target revision from %d to %d", settled.Revision, after.Revision)
	}
	var receipts int
	_, err = store.ReplayJournalFrom(c.ctx, authority.JournalCursor{}, func(entry authority.JournalEntry) error {
		if entry.Entity == defender.Entity && entry.Effect != nil &&
			entry.Effect.Kind == entity.SetComponent && entry.Effect.Key == mmo.HealthKey {
			receipts++
		}
		return nil
	})
	if err != nil || receipts != 1 {
		t.Fatalf("cross-worker strike receipts = %d: %v", receipts, err)
	}
	t.Logf("one cross-worker strike receipt and unchanged target revision after attacker handoff")
}
