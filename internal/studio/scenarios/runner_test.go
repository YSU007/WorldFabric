package scenarios

import (
	"context"
	"errors"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/profiles/slg"
)

func TestCommandIdempotencyAndScenarioCleanup(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	runner := New(ctx)
	defer runner.Stop()
	first, err := runner.Load(ctx, "mmo-seamless")
	if err != nil {
		t.Fatal(err)
	}
	active := runner.current
	_, backend := runner.Active()
	caps, err := backend.Capabilities(ctx)
	if err != nil {
		t.Fatal(err)
	}
	getHP := func() string {
		detail, err := backend.Entity(ctx, caps.WorldID, caps.Spaces[0].ID, first.Target)
		if err != nil {
			t.Fatal(err)
		}
		return string(detail.Components[mmo.HealthKey])
	}
	if getHP() != "100" {
		t.Fatal("unexpected initial health")
	}
	for range 2 {
		out, err := runner.Command(ctx, Command{InstanceID: first.InstanceID, ID: "strike-once", Action: "strike"})
		if err != nil || !out.Accepted {
			t.Fatalf("strike %+v %v", out, err)
		}
		if getHP() != "90" {
			t.Fatal("deduplicated strike dealt damage more than once")
		}
	}
	aoi, err := runner.PlayerView(ctx, first.InstanceID)
	if err != nil || len(aoi.Visible) == 0 || len(aoi.Visible) >= 6 {
		t.Fatalf("unexpected player AOI: %+v %v", aoi, err)
	}
	second, err := runner.Load(ctx, "mmo-seamless")
	if err != nil || first.InstanceID == second.InstanceID {
		t.Fatalf("reset %+v %v", second, err)
	}
	select {
	case <-active.done:
	default:
		t.Fatal("reset leaked the old scenario runtime")
	}
	if _, err := runner.Command(ctx, Command{InstanceID: first.InstanceID, ID: "old", Action: "move"}); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("stale scenario command accepted: %v", err)
	}
	runner.Stop()
	if _, source := runner.Active(); source != nil {
		t.Fatal("unloaded scenario still active")
	}
}

func TestSLGServerRouteCrossesWithStickyAuthority(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	runner := New(ctx)
	defer runner.Stop()
	state, err := runner.Load(ctx, "slg-sticky")
	if err != nil {
		t.Fatal(err)
	}
	_, backend := runner.Active()
	caps, err := backend.Capabilities(ctx)
	if err != nil {
		t.Fatal(err)
	}
	before, err := backend.Entity(ctx, caps.WorldID, caps.Spaces[0].ID, state.Actor)
	if err != nil {
		t.Fatal(err)
	}
	result, err := runner.Command(ctx, Command{
		InstanceID: state.InstanceID, ID: "march", Action: "march", Vector: foundation.Vec2{X: 6}, Speed: 10,
	})
	if err != nil || !result.Accepted {
		t.Fatalf("march %+v %v", result, err)
	}
	pending, err := backend.Entity(ctx, caps.WorldID, caps.Spaces[0].ID, state.Actor)
	if err != nil || pending.TimerScope != "local-plan" || pending.Timers == nil || len(*pending.Timers) == 0 || (*pending.Timers)[0].SimTimeNS == nil {
		t.Fatalf("local plan timers %+v %v", pending, err)
	}
	troop, err := runner.Troop(ctx, state.InstanceID)
	if err != nil || troop.ArrivalAt.IsZero() || troop.Status != slg.Marching {
		t.Fatalf("troop %+v %v", troop, err)
	}
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			t.Fatal("sticky march did not cross the boundary")
		case <-ticker.C:
			detail, err := backend.Entity(ctx, caps.WorldID, caps.Spaces[0].ID, state.Actor)
			if err != nil {
				t.Fatal(err)
			}
			if detail.SpatialCell == "east" {
				if detail.AuthorityCell != before.AuthorityCell || detail.Epoch != before.Epoch || detail.ID != before.ID {
					t.Fatalf("sticky authority changed: %+v -> %+v", before, detail)
				}
				events, err := runner.Events(state.InstanceID)
				if err != nil {
					t.Fatal(err)
				}
				for _, event := range events.Events {
					if event.Type == "timer.fired" && event.EntityID == state.Actor {
						return
					}
				}
			}
		}
	}
}
