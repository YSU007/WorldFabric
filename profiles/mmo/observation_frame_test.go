package mmo_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"slices"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/profiles/mmo"
)

type indexedLocal struct{ *profile.Local }

func (r indexedLocal) QueryIndexedSnapshot(ctx context.Context, bounds foundation.Bounds) (*profile.IndexedSnapshot, error) {
	region, err := interest.Rectangle(bounds)
	if err != nil {
		return nil, err
	}
	views, err := r.Query(ctx, region)
	if err != nil {
		return nil, err
	}
	return profile.NewIndexedSnapshot(ctx, views)
}

func TestObservationFramePreservesPolicyAndOwnsOutput(t *testing.T) {
	for _, mode := range []string{"ordinary", "indexed-custom", "indexed-default"} {
		for _, limit := range []int{0, 1, 16, 512} {
			t.Run(fmt.Sprintf("%s/%d", mode, limit), func(t *testing.T) {
				testFramePolicy(t, mode, limit)
			})
		}
	}
}

func testFramePolicy(t *testing.T, mode string, limit int) {
	ctx := context.Background()
	cfg := mmoConfig()
	cfg.AOIMaxEntities = limit
	cfg.Visibility = func(observer, target entity.View) bool {
		return string(target.Components["team"]) == string(observer.Components["team"])
	}
	_, local := localWorld(t, cfg.TickInterval)
	var runtime profile.Runtime = local
	if mode != "ordinary" {
		runtime = indexedLocal{Local: local}
	}
	if mode == "indexed-default" {
		cfg.Visibility = nil
	}
	game := createGame(t, runtime, cfg)
	actors := []foundation.EntityID{
		join(t, game, "west", foundation.Vec2{X: -2}),
		join(t, game, "east", foundation.Vec2{X: 2}),
	}
	previous := make(map[foundation.EntityID]struct{})
	rng := rand.New(rand.NewSource(213))
	for i := range 250 {
		id := addNPC(t, game, fmt.Sprintf("npc-%d", i), foundation.Vec2{
			X: float64(rng.Intn(22) - 11), Y: float64(rng.Intn(16) - 8),
		})
		if i%3 == 0 {
			previous[id] = struct{}{}
		}
		if i%5 == 0 {
			cmd := entity.Command{Target: id, Kind: entity.SetComponent, Key: "team",
				Component: entity.Component{Public: true, Data: []byte("hidden")}}
			if err := local.Apply(ctx, fmt.Sprint(i), cmd); err != nil {
				t.Fatal(err)
			}
		}
	}
	frame, err := game.OpenObservationFrame(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, actor := range actors {
		want, err := game.Observe(ctx, actor, previous)
		if err != nil {
			t.Fatal(err)
		}
		got, err := frame.Observe(ctx, actor, previous)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("frame observation does not match direct query for actor %d: %v", actor, err)
		}
		if limit > 0 && cap(got) != len(got) {
			t.Fatalf("limited frame returned %d views using capacity %d", len(got), cap(got))
		}
		delete(got[0].Components, mmo.NameKey)
		again, err := frame.Observe(ctx, actor, previous)
		if err != nil || !reflect.DeepEqual(again, want) {
			t.Fatalf("caller mutated the frame: %v", err)
		}
	}
	moved := foundation.Vec2{X: -3}
	if err := local.Apply(ctx, "move-frame-actor", entity.Command{Target: actors[0], Kind: entity.Move, Vector: moved}); err != nil {
		t.Fatal(err)
	}
	old, err := frame.Observe(ctx, actors[0], nil)
	if err != nil {
		t.Fatal(err)
	}
	fresh, err := game.OpenObservationFrame(ctx)
	if err != nil {
		t.Fatal(err)
	}
	next, err := fresh.Observe(ctx, actors[0], nil)
	if err != nil || len(old) == 0 || len(next) == 0 || old[0].ID != actors[0] || next[0].ID != actors[0] ||
		old[0].Position == moved || next[0].Position != moved {
		t.Fatalf("frame position failed to remain fixed: %v", err)
	}
	if err := game.Leave(ctx, actors[0]); err != nil {
		t.Fatal(err)
	}
	if _, err := frame.Observe(ctx, actors[0], nil); !errors.Is(err, entity.ErrNotFound) {
		t.Fatalf("closed session can observe a frame: %v", err)
	}
}

func TestObservationFramePreservesHiddenSelfAndEmptyResults(t *testing.T) {
	for _, tc := range []struct {
		name    string
		limit   int
		showNPC bool
		wantNil bool
	}{
		{name: "only neighbor", limit: 512, showNPC: true},
		{name: "empty limited", limit: 512},
		{name: "empty unlimited", wantNil: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			cfg := mmoConfig()
			cfg.AOIMaxEntities = tc.limit
			cfg.Visibility = func(_, target entity.View) bool {
				return tc.showNPC && target.Kind == mmo.KindNPC
			}
			_, local := localWorld(t, cfg.TickInterval)
			game := createGame(t, local, cfg)
			actor := join(t, game, "observer", foundation.Vec2{})
			target := addNPC(t, game, "neighbor", foundation.Vec2{X: 1})
			frame, err := game.OpenObservationFrame(ctx)
			if err != nil {
				t.Fatal(err)
			}
			got, err := frame.Observe(ctx, actor, nil)
			if err != nil || (got == nil) != tc.wantNil || len(got) != cap(got) {
				t.Fatalf("unexpected result slice: %v len=%d cap=%d error=%v", got, len(got), cap(got), err)
			}
			if tc.showNPC {
				if len(got) != 1 || got[0].ID != target {
					t.Fatalf("hidden self occupied a result slot: %v", got)
				}
			} else if len(got) != 0 {
				t.Fatalf("visibility rejected all entities but returned %v", got)
			}
		})
	}
}

type frameGapRuntime struct {
	profile.Runtime
	bounds foundation.Bounds
	gap    foundation.EntityID
}

func (r frameGapRuntime) Query(ctx context.Context, region interest.Region) ([]entity.View, error) {
	views, err := r.Runtime.Query(ctx, region)
	if region.Bounds() == r.bounds {
		views = slices.DeleteFunc(views, func(view entity.View) bool { return view.ID == r.gap })
	}
	return views, err
}

func TestObservationFrameResolvesLivePlayerMissingDuringHandoff(t *testing.T) {
	ctx := context.Background()
	cfg := mmoConfig()
	_, local := localWorld(t, cfg.TickInterval)
	runtime := &frameGapRuntime{Runtime: local, bounds: cfg.Bounds}
	game := createGame(t, runtime, cfg)
	actor := join(t, game, "moving actor", foundation.Vec2{})
	addNPC(t, game, "neighbor", foundation.Vec2{X: 1})
	runtime.gap = actor
	frame, err := game.OpenObservationFrame(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want, err := game.Observe(ctx, actor, nil)
	if err != nil || len(want) != 2 {
		t.Fatalf("direct observation = %+v, %v", want, err)
	}
	got, err := frame.Observe(ctx, actor, nil)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("frame missed live actor = %+v, %v", got, err)
	}
}
