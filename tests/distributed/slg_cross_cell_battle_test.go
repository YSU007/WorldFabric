package distributed_test

import (
	"errors"
	"fmt"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/profiles/slg"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeSLGBattleSettlesAtRemoteTargetAuthority(t *testing.T) {
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.SimulationMode = simulation.EventDriven
	})
	store := geometryAuthorityStore(c)
	runtime, err := profilemesh.New(c.config, []string{c.west}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	config := slg.DefaultConfig()
	config.Bounds, config.ChunkSize = c.config.Bounds, c.config.ChunkSize
	game, err := slg.New(runtime, config)
	if err != nil {
		t.Fatal(err)
	}
	source, err := game.AddTroop(c.ctx, "blue", "source", foundation.Vec2{X: -1}, 40)
	if err != nil {
		t.Fatal(err)
	}
	target, err := game.AddTroop(c.ctx, "red", "target", foundation.Vec2{X: 1}, 30)
	if err != nil {
		t.Fatal(err)
	}
	beforeSource := failoverRecord(t, c.ctx, store, source)
	beforeTarget := failoverRecord(t, c.ctx, store, target)
	requireAuthority(t, beforeSource.Authority, source, "west", 1)
	requireAuthority(t, beforeTarget.Authority, target, "east", 1)
	request := slg.BattleRequest{ID: "remote-target-battle", Troop: source, Target: target}
	if err := game.Battle(c.ctx, "blue", request); !errors.Is(err, profile.ErrDenied) {
		t.Fatalf("camera visibility allowed an unauthorized battle: %v", err)
	}

	config.Visibility = func(observer string, candidate entity.View) bool {
		return observer == "blue" && candidate.ID == target
	}
	battle, err := slg.New(runtime, config)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := battle.Battle(c.ctx, "blue", request); err != nil {
			t.Fatal(err)
		}
	}
	after := failoverRecord(t, c.ctx, store, target)
	sourceAfter := failoverRecord(t, c.ctx, store, source)
	if sourceAfter.Revision != beforeSource.Revision || after.Authority != beforeTarget.Authority ||
		after.Fencing != beforeTarget.Fencing || after.State.ViewVersion != beforeTarget.State.ViewVersion+1 ||
		string(after.State.Components[slg.UnitsKey].Data) != "20" {
		t.Fatalf("unexpected authoritative battle result: source revision %d, target %+v", sourceAfter.Revision, after)
	}
	receipts := 0
	_, err = store.ReplayJournal(c.ctx, beforeTarget.Revision, func(entry authority.JournalEntry) error {
		if entry.Entity != target {
			return nil
		}
		receipts++
		if entry.Owner != "east" || entry.Epoch != after.Authority.Epoch || entry.Outcome != authority.Applied ||
			entry.Effect == nil || entry.Effect.Key != slg.UnitsKey || string(entry.Effect.Component.Data) != "20" {
			return fmt.Errorf("invalid target battle receipt: %+v", entry)
		}
		return nil
	})
	if err != nil || receipts != 1 {
		t.Fatalf("target battle receipts = %d: %v", receipts, err)
	}
	t.Log("west ingress routed a cross-cell battle to east and the durable journal held one target settlement")
}
