package workload

import (
	"context"
	"errors"
	"math/rand"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/profiles/mmo"
)

type observedInput struct {
	id        string
	command   entity.Command
	condition entity.PublicUintCondition
}

type recoveryRuntime struct {
	profile.Runtime
	spawned foundation.EntityID
	inputs  []observedInput
	queries int
}

func (r *recoveryRuntime) Spawn(context.Context, entity.Spec) (foundation.EntityID, error) {
	r.spawned++
	return r.spawned, nil
}

func (r *recoveryRuntime) ApplyGuardedVelocity(_ context.Context, id string, command entity.Command, condition entity.PublicUintCondition) (bool, error) {
	r.inputs = append(r.inputs, observedInput{id, command, condition})
	if len(r.inputs) == 1 {
		return true, profile.ErrUnavailable
	}
	if command.Target == 3 {
		return true, profile.ErrConflict
	}
	return true, nil
}

func (r *recoveryRuntime) QuerySnapshot(context.Context, interest.Region) ([]entity.View, error) {
	r.queries++
	if r.queries == 1 {
		return nil, profile.ErrUnavailable
	}
	return nil, nil
}

func TestMMORoundReplayPreservesIntentAndInitialOffer(t *testing.T) {
	rt := &recoveryRuntime{}
	conf := mmo.DefaultConfig()
	conf.Bounds = foundation.Bounds{Max: foundation.Vec2{X: 10, Y: 10}}
	game, err := mmo.New(rt, conf)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var players []foundation.EntityID
	for _, name := range []string{"one", "two", "three"} {
		id, err := game.Join(ctx, profile.JoinRequest{Name: name, Position: foundation.Vec2{X: 2, Y: 2}})
		if err != nil {
			t.Fatal(err)
		}
		players = append(players, id)
	}
	report := &Report{MMORoundRecovery: &MMORoundRecovery{}}
	env := &environment{report: report, moverIDs: players, random: rand.New(rand.NewSource(42)),
		config: runConfig{Config: Config{Parallelism: 1, Distribution: "walk"}, roundInterval: time.Second}}
	scenario := mmoScenario{environment: env, game: game, velocity: 8}
	scenario.submitInputs(ctx, 0)
	var order []foundation.EntityID
	for _, input := range rt.inputs {
		order = append(order, input.command.Target)
	}
	if !slices.Equal(order, []foundation.EntityID{1, 2, 3, 1}) || len(rt.inputs) != 4 ||
		rt.inputs[0].id != rt.inputs[3].id || rt.inputs[0].command.Vector != rt.inputs[3].command.Vector ||
		rt.inputs[0].condition != rt.inputs[3].condition {
		t.Fatalf("offer or replay changed: %+v", rt.inputs)
	}
	logical := env.work.finish(time.Second).Operations["input"]
	if logical.Attempts != 3 || logical.Errors != 1 || logical.ErrorClasses["unknown"] != 1 ||
		len(logical.ErrorClasses) != 1 || !errors.Is(env.work.first, profile.ErrConflict) {
		t.Fatalf("logical inputs were miscounted: %+v (%v)", logical, env.work.first)
	}
	if _, err := scenario.openObservationFrame(ctx); err != nil {
		t.Fatal(err)
	}
	if got := *report.MMORoundRecovery; got != (MMORoundRecovery{InputReplays: 1, InputsRecovered: 1, FrameReplays: 1, FramesRecovered: 1}) || rt.queries != 2 {
		t.Fatalf("replays: %+v, queries: %d", got, rt.queries)
	}
}

func TestMMORoundReplayKeepsFailureWhenSlotIsCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	results := []mmoOperation{{attempted: true, err: profile.ErrUnavailable}, {attempted: false}}
	started := []time.Time{time.Now(), {}}
	replayed, recovered := replayMMOInputs(ctx, results, 2, started, func(context.Context, int) mmoOperation {
		t.Fatal("replay ran after cancellation")
		return mmoOperation{}
	})
	if replayed != 0 || recovered != 0 || results[0].err != profile.ErrUnavailable || results[1].attempted {
		t.Fatalf("original outcomes changed: %d %d %+v", replayed, recovered, results)
	}
}

func TestMMORoundReplayUsesRemainingSlotAfterRepeatedUnavailability(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 350*time.Millisecond)
	defer cancel()
	results := []mmoOperation{{attempted: true, err: profile.ErrUnavailable}}
	started := []time.Time{time.Now()}
	attempts := 0
	replayed, recovered := replayMMOInputs(ctx, results, 1, started, func(ctx context.Context, _ int) mmoOperation {
		if err := ctx.Err(); err != nil {
			return mmoOperation{err: err}
		}
		attempts++
		if attempts == 1 {
			return mmoOperation{err: profile.ErrUnavailable}
		}
		return mmoOperation{}
	})
	if replayed != 2 || recovered != 1 || results[0].err != nil {
		t.Fatalf("second retry did not complete in the slot: %d %d %+v", replayed, recovered, results[0])
	}
}
