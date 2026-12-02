package distributed_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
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
	hook := &battleCommitHook{Runtime: runtime}
	battle, err := slg.New(hook, config)
	if err != nil {
		t.Fatal(err)
	}
	var rejected authority.CommandKey
	hook.apply = func(ctx context.Context, id string, command entity.ConditionedCommand) error {
		if command.Source.Source != source || command.Source.Revision != uint64(beforeSource.Revision) ||
			command.Source.Node != "west" || command.Source.Epoch != beforeSource.Authority.Epoch ||
			command.Command.Target != target {
			t.Fatalf("battle did not pass the observed western authority and target: %+v", command)
		}
		var err error
		rejected, err = authority.ConditionedKey(id, command)
		if err != nil {
			t.Fatal(err)
		}
		moved := c.awaitCommand(c.west, moveRequest("stale-battle-source-crosses", source, 8))
		requireAuthority(t, moved, source, "east", beforeSource.Authority.Epoch+1)
		return runtime.ApplyConditioned(ctx, id, command)
	}
	stale := slg.BattleRequest{ID: "stale-source-battle", Troop: source, Target: target}
	if err := battle.Battle(c.ctx, "blue", stale); !errors.Is(err, entity.ErrVersionConflict) || rejected.ID == "" {
		t.Fatalf("battle with a migrated source observation returned %v, want version conflict", err)
	}
	if current := failoverRecord(t, c.ctx, store, target); !reflect.DeepEqual(current, beforeTarget) {
		t.Fatalf("stale source mutated the target: %+v", current)
	}
	if present, err := store.LookupReceipt(c.ctx, target, rejected); err != nil || present {
		t.Fatalf("stale source created a settlement receipt: found %t, error %v", present, err)
	}

	returned := c.awaitCommand(c.east, moveRequest("battle-source-returns-within-range", source, -1))
	requireAuthority(t, returned, source, "west", beforeSource.Authority.Epoch+2)
	readySource := failoverRecord(t, c.ctx, store, source)
	lostReply := errors.New("conditioned battle committed but profile did not receive the result")
	var sealed entity.ConditionedCommand
	var sealedID string
	hook.apply = func(ctx context.Context, id string, command entity.ConditionedCommand) error {
		if err := runtime.ApplyConditioned(ctx, id, command); err != nil {
			return err
		}
		sealedID, sealed = id, command
		return lostReply
	}
	if err := battle.Battle(c.ctx, "blue", request); !errors.Is(err, lostReply) {
		t.Fatalf("expected an ambiguous result after the target committed: %v", err)
	}

	after := failoverRecord(t, c.ctx, store, target)
	sourceAfter := failoverRecord(t, c.ctx, store, source)
	if sourceAfter.Authority != readySource.Authority || sourceAfter.Fencing != readySource.Fencing ||
		!reflect.DeepEqual(sourceAfter.State, readySource.State) || after.Authority != beforeTarget.Authority ||
		after.Fencing != beforeTarget.Fencing || after.State.ViewVersion != beforeTarget.State.ViewVersion+1 ||
		string(after.State.Components[slg.UnitsKey].Data) != "20" {
		t.Fatalf("unexpected authoritative battle result: source %+v, target %+v", sourceAfter, after)
	}
	movedAgain := c.awaitCommand(c.west, moveRequest("committed-battle-source-crosses", source, 9))
	requireAuthority(t, movedAgain, source, "east", returned.Epoch+1)
	replayed := false
	hook.apply = func(ctx context.Context, id string, command entity.ConditionedCommand) error {
		if id != sealedID || !reflect.DeepEqual(command, sealed) {
			t.Fatalf("replay did not resend the original conditioned request: %+v", command)
		}
		err := runtime.ApplyConditioned(ctx, id, command)
		replayed = err == nil
		return err
	}
	if err := battle.Battle(c.ctx, "blue", request); err != nil || !replayed {
		t.Fatalf("settled battle did not replay through the target authority after source handoff: %v", err)
	}
	if current := failoverRecord(t, c.ctx, store, target); !reflect.DeepEqual(current, after) {
		t.Fatalf("replay settled twice or changed the target: %+v", current)
	}

	receipts := 0
	settledKey, err := authority.ConditionedKey(sealedID, sealed)
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.ReplayJournal(c.ctx, beforeTarget.Revision, func(entry authority.JournalEntry) error {
		if entry.Entity != target {
			return nil
		}
		receipts++
		if entry.ID != settledKey.ID || entry.Digest != settledKey.Digest || entry.Owner != "east" ||
			entry.Epoch != after.Authority.Epoch || entry.Outcome != authority.Applied ||
			entry.Effect == nil || entry.Effect.Key != slg.UnitsKey || string(entry.Effect.Component.Data) != "20" {
			return fmt.Errorf("invalid target battle receipt: %+v", entry)
		}
		return nil
	})
	if err != nil || receipts != 1 {
		t.Fatalf("target battle receipts = %d: %v", receipts, err)
	}
	t.Log("east rejected a stale western source, settled a valid battle once and replayed its receipt after a source handoff")
}

type battleCommitHook struct {
	*profilemesh.Runtime
	apply func(context.Context, string, entity.ConditionedCommand) error
}

func (r *battleCommitHook) ApplyConditioned(ctx context.Context, id string, command entity.ConditionedCommand) error {
	return r.apply(ctx, id, command)
}
