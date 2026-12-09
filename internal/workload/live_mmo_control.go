package workload

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"math"
	"strconv"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
)

const liveControlLeaseDuration = 750 * time.Millisecond

type liveControlLease struct {
	player           foundation.EntityID
	token, operation string
	velocity         foundation.Vec2
	sequence         uint32
	deadline         time.Time
	timer            *time.Timer
}

type LivePlayerControl struct {
	Player    foundation.EntityID
	Action    string
	Token     string
	Sequence  uint32
	Direction foundation.Vec2
}

// ControlPlayer serializes the keyboard lease with server-driven input, so a
// player's automatic velocity cannot race a human command to its authority.
func (p *LiveMMO) ControlPlayer(ctx, world context.Context, command LivePlayerControl) (string, error) {
	p.controlMu.Lock()
	defer p.controlMu.Unlock()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := world.Err(); err != nil {
		return "", err
	}
	if command.Action == "keyboard-enter" {
		if command.Token != "" || command.Sequence != 0 || command.Direction != (foundation.Vec2{}) {
			return "", profile.ErrInput
		}
		if p.control != nil {
			return "", profile.ErrConflict
		}
		var seed [32]byte
		if _, err := rand.Read(seed[:]); err != nil {
			return "", err
		}
		lease := &liveControlLease{player: command.Player, token: hex.EncodeToString(seed[:16]),
			operation: "live-keyboard-" + hex.EncodeToString(seed[16:])}
		if err := p.game.Input(ctx, lease.player, profile.InputRequest{ID: lease.operation + "-enter"}); err != nil {
			return "", err
		}
		lease.deadline = time.Now().Add(liveControlLeaseDuration)
		p.control = lease
		lease.timer = time.AfterFunc(liveControlLeaseDuration, func() { p.expireLiveControl(world, lease) })
		return lease.token, nil
	}
	lease := p.control
	if lease == nil || command.Player != lease.player || command.Token != lease.token || !time.Now().Before(lease.deadline) {
		return "", profile.ErrConflict
	}
	if command.Action == "keyboard-leave" {
		if command.Sequence != 0 || command.Direction != (foundation.Vec2{}) {
			return "", profile.ErrInput
		}
		return "", p.stopLiveControl(ctx, lease)
	}
	if command.Action != "keyboard-move" || !liveKeyboardAxis(command.Direction.X) || !liveKeyboardAxis(command.Direction.Y) {
		return "", profile.ErrInput
	}
	if command.Sequence <= lease.sequence {
		return "", profile.ErrConflict
	}
	velocity := command.Direction
	if length := math.Hypot(velocity.X, velocity.Y); length > 0 {
		velocity.X *= p.config.MaxSpeed / length
		velocity.Y *= p.config.MaxSpeed / length
	}
	if velocity != lease.velocity {
		op := lease.operation + "-" + strconv.FormatUint(uint64(command.Sequence), 10)
		if err := p.game.Input(ctx, lease.player, profile.InputRequest{ID: op, Velocity: velocity}); err != nil {
			// The input may have committed before an ambiguous response. Force a
			// zero-velocity settlement on expiry in that case.
			lease.velocity = velocity
			return "", err
		}
	}
	lease.velocity, lease.sequence = velocity, command.Sequence
	lease.deadline = time.Now().Add(liveControlLeaseDuration)
	return "", nil
}

func liveKeyboardAxis(value float64) bool { return value == -1 || value == 0 || value == 1 }

func (p *LiveMMO) stopLiveControl(ctx context.Context, lease *liveControlLease) error {
	input := profile.InputRequest{ID: lease.operation + "-stop"}
	if err := p.game.Input(ctx, lease.player, input); err != nil && !errors.Is(err, entity.ErrNotFound) {
		return err
	}
	lease.timer.Stop()
	p.control = nil
	return nil
}

func (p *LiveMMO) expireLiveControl(world context.Context, lease *liveControlLease) {
	p.controlMu.Lock()
	defer p.controlMu.Unlock()
	if p.control != lease {
		return
	}
	if world.Err() != nil {
		p.control = nil
		return
	}
	if remaining := time.Until(lease.deadline); remaining > 0 {
		lease.timer.Reset(remaining)
		return
	}
	ctx, cancel := context.WithTimeout(world, 500*time.Millisecond)
	defer cancel()
	if p.stopLiveControl(ctx, lease) != nil {
		lease.timer.Reset(200 * time.Millisecond)
	}
}

func (p *LiveMMO) ClosePlayerControl() {
	p.controlMu.Lock()
	defer p.controlMu.Unlock()
	if p.control != nil {
		p.control.timer.Stop()
		p.control = nil
	}
}
