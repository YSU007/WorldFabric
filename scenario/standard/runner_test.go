package standard

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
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

func TestSLGTroopFogViewPublishesAuthorizedMembership(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	runner := New(ctx)
	defer runner.Stop()
	state, err := runner.Load(ctx, "slg-sticky")
	if err != nil {
		t.Fatal(err)
	}
	if state.PlayerPerspective != "slg-fog" {
		t.Fatalf("perspective %q", state.PlayerPerspective)
	}
	_, backend := runner.Active()
	caps, err := backend.Capabilities(ctx)
	if err != nil {
		t.Fatal(err)
	}
	reader := backend.(v1.EventReader)
	const harbor, outpost, iron = "2", "3", "4"
	actor := strconv.FormatUint(uint64(state.Actor), 10)
	contains := func(view PlayerView, id string) bool {
		return slices.ContainsFunc(view.Visible, func(e PlayerEntity) bool { return strconv.FormatUint(uint64(e.ID), 10) == id })
	}
	first, err := runner.PlayerView(ctx, state.InstanceID)
	if err != nil || first.Sequence != 1 || first.Bounds == nil || !contains(first, actor) ||
		!contains(first, harbor) || contains(first, outpost) || len(first.Visible) != 2 {
		t.Fatalf("first authorized frame %+v, err %v", first, err)
	}
	cancelled, endCapture := context.WithCancel(ctx)
	endCapture()
	if _, err := runner.PlayerView(cancelled, state.InstanceID); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled capture: %v", err)
	}
	second, err := runner.PlayerView(ctx, state.InstanceID)
	if err != nil || second.Sequence != 2 || len(second.Entered)+len(second.Left) != 0 {
		t.Fatalf("unchanged frame %+v, err %v", second, err)
	}
	result, err := runner.Command(ctx, Command{InstanceID: state.InstanceID, ID: "fog-march",
		Action: "march", Vector: foundation.Vec2{X: 19}, Speed: 18})
	if err != nil || !result.Accepted {
		t.Fatalf("march %+v, err %v", result, err)
	}
	var entered, left bool
	ticker := time.NewTicker(40 * time.Millisecond)
	defer ticker.Stop()
	for !entered || !left {
		select {
		case <-ctx.Done():
			t.Fatalf("real march did not produce the expected fog transition (entered=%v, left=%v)", entered, left)
		case <-ticker.C:
			frame, err := runner.PlayerView(ctx, state.InstanceID)
			if err != nil {
				t.Fatal(err)
			}
			if contains(frame, outpost) {
				t.Fatalf("camera leaked an enemy city %+v", frame)
			}
			entered = entered || slices.Contains(frame.Entered, iron) && contains(frame, iron)
			left = left || slices.Contains(frame.Left, harbor) && !contains(frame, harbor)
		}
	}
	runner.Stop()
	page, err := reader.Events(ctx, v1.EventQuery{World: caps.WorldID, Space: caps.Spaces[0].ID, Limit: v1.MaxEventPage})
	if err != nil || len(page.Gap) != 0 {
		t.Fatalf("events %+v, err %v", page, err)
	}
	type transition struct {
		kind string
		id   string
	}
	var relevant []transition
	var ref string
	for _, event := range page.Events {
		switch event.Type {
		case "observer.created", "aoi.enter", "aoi.leave", "observer.closed":
			raw, err := json.Marshal(event.Payload)
			if err != nil {
				t.Fatal(err)
			}
			var payload struct {
				ObserverEntity string `json:"observerEntity"`
				ObserverRef    string `json:"observerRef"`
				Reason         string `json:"reason"`
				Scope          string `json:"scope"`
			}
			if err := json.Unmarshal(raw, &payload); err != nil {
				t.Fatal(err)
			}
			if payload.Reason != "slg_troop_camera" {
				continue
			}
			if ref == "" {
				ref = payload.ObserverRef
			}
			if ref == "" || payload.ObserverRef != ref || payload.ObserverEntity != actor ||
				payload.Scope != "player_projection" || event.EventOrigin != "native.runtime" {
				t.Fatalf("invalid native observer event %+v, payload %+v", event, payload)
			}
			relevant = append(relevant, transition{event.Type, strconv.FormatUint(uint64(event.EntityID), 10)})
		}
	}
	if len(relevant) < 5 || relevant[0] != (transition{"observer.created", actor}) ||
		relevant[len(relevant)-1] != (transition{"observer.closed", actor}) ||
		!slices.Contains(relevant, transition{"aoi.enter", harbor}) ||
		!slices.Contains(relevant, transition{"aoi.leave", harbor}) ||
		!slices.Contains(relevant, transition{"aoi.enter", iron}) ||
		slices.Contains(relevant, transition{"aoi.enter", outpost}) {
		t.Fatalf("native authorized transitions %+v", relevant)
	}
}
