package standard

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

func TestKeyboardMovementLeaseWithActualRuntime(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	runner := New(ctx)
	defer runner.Stop()
	state, err := runner.Load(ctx, "mmo-seamless")
	if err != nil {
		t.Fatal(err)
	}
	_, backend := runner.Active()
	actor := func() v1.Detail {
		t.Helper()
		detail, err := backend.Entity(ctx, "mmo-seamless", "overworld", state.Actor)
		if err != nil || detail.Velocity == nil {
			t.Fatalf("read authoritative actor: %v, %+v", err, detail)
		}
		return detail
	}
	command := func(action, lease string, sequence uint32, direction foundation.Vec2) (Result, error) {
		return runner.Command(ctx, Command{InstanceID: state.InstanceID, ID: "test-keyboard-command",
			Action: action, InputLease: lease, InputSequence: sequence, Vector: direction})
	}
	start := func() string {
		t.Helper()
		result, err := command("keyboard-enter", "", 0, foundation.Vec2{})
		if err != nil || !result.Accepted || result.InputLease == "" {
			t.Fatalf("enter: %+v %v", result, err)
		}
		return result.InputLease
	}
	expectError := func(want error, action, lease string, sequence uint32, direction foundation.Vec2) {
		t.Helper()
		result, err := command(action, lease, sequence, direction)
		if !errors.Is(err, want) || result.Accepted {
			t.Fatalf("%s: got %+v %v, want %v", action, result, err, want)
		}
	}
	zero := foundation.Vec2{}
	east := foundation.Vec2{X: 1}
	northeast := foundation.Vec2{X: 1, Y: 1}
	lease := start()
	expectError(v1.ErrConflict, "keyboard-enter", "", 0, zero)
	expectError(v1.ErrConflict, "keyboard-move", "unrelated-lease", 1, east)
	expectError(v1.ErrBadQuery, "keyboard-move", lease, 1, foundation.Vec2{X: 2})
	if result, err := command("keyboard-move", lease, 1, northeast); err != nil || !result.Accepted {
		t.Fatalf("move: %+v %v", result, err)
	}
	expectError(v1.ErrConflict, "keyboard-move", lease, 1, zero)
	expectError(v1.ErrConflict, "move", "", 0, zero)
	velocity := *actor().Velocity
	if velocity.X <= 0 || velocity.X != velocity.Y || math.Abs(math.Hypot(velocity.X, velocity.Y)-keyboardMovementSpeed) > 1e-12 {
		t.Fatalf("Runtime velocity did not match the normalized direction: %+v", velocity)
	}
	if result, err := command("keyboard-move", lease, 2, northeast); err != nil || !result.Accepted {
		t.Fatalf("renew: %+v %v", result, err)
	}
	initial := actor().Position
	ticker := time.NewTicker(15 * time.Millisecond)
	defer ticker.Stop()
	for *actor().Velocity != zero {
		select {
		case <-ctx.Done():
			t.Fatal("Runtime failed to stop after renewals ended")
		case <-ticker.C:
		}
	}
	stopped := actor().Position
	if stopped.X <= initial.X || stopped.Y <= initial.Y {
		t.Fatalf("authoritative position did not move before timeout: initial %+v stopped %+v", initial, stopped)
	}
	expectError(v1.ErrConflict, "keyboard-move", lease, 3, east)
	next := start()
	if next == lease {
		t.Fatal("reenter reused an expired lease")
	}
	for _, action := range []string{"keyboard-move", "keyboard-leave"} {
		direction, sequence := east, uint32(1)
		if action == "keyboard-leave" {
			direction, sequence = zero, 0
		}
		if result, err := command(action, next, sequence, direction); err != nil || !result.Accepted {
			t.Fatalf("%s: %+v %v", action, result, err)
		}
	}
	if *actor().Velocity != zero {
		t.Fatal("leaving did not stop the Runtime")
	}
	if _, err := runner.Load(ctx, "slg-march"); err != nil {
		t.Fatal(err)
	}
	expectError(v1.ErrNotFound, "keyboard-move", next, 2, east)
	state, _ = runner.Active()
	expectError(v1.ErrUnsupported, "keyboard-enter", "", 0, zero)
}
