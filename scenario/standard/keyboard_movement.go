package standard

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"math"
	"strconv"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	v1 "distributed_world_engine/management/v1"
)

const (
	keyboardLeaseDuration = 750 * time.Millisecond
	keyboardMovementSpeed = 8
)

// The Runner mutex serializes the lease with all scenario inputs and teardown.
type keyboardMovement struct {
	token     string
	operation string
	deadline  time.Time
	timer     *time.Timer
	sequence  uint32
	velocity  foundation.Vec2
}

func (r *Runner) keyboardCommand(ctx context.Context, s *run, c Command) (string, error) {
	if s.mmo == nil {
		return "", v1.ErrUnsupported
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if c.Action == "keyboard-enter" {
		if c.InputLease != "" || c.InputSequence != 0 || c.Vector != (foundation.Vec2{}) {
			return "", v1.ErrBadQuery
		}
		if s.keyboard != nil {
			return "", v1.ErrConflict
		}
		var seed [32]byte
		if _, err := rand.Read(seed[:]); err != nil {
			return "", err
		}
		lease := &keyboardMovement{token: hex.EncodeToString(seed[:16]), operation: "studio-keyboard-" + hex.EncodeToString(seed[16:])}
		if err := s.applyKeyboardVelocity(ctx, lease.operation+"-enter", foundation.Vec2{}); err != nil {
			return "", err
		}
		lease.deadline = time.Now().Add(keyboardLeaseDuration)
		lease.timer = time.AfterFunc(keyboardLeaseDuration, func() { r.expireKeyboard(s, lease) })
		s.keyboard = lease
		return lease.token, nil
	}
	lease := s.keyboard
	if lease == nil || c.InputLease != lease.token || !time.Now().Before(lease.deadline) {
		return "", v1.ErrConflict
	}
	if c.Action == "keyboard-leave" {
		if c.InputSequence != 0 || c.Vector != (foundation.Vec2{}) {
			return "", v1.ErrBadQuery
		}
		return "", s.stopKeyboard(ctx)
	}
	if !keyboardAxis(c.Vector.X) || !keyboardAxis(c.Vector.Y) {
		return "", v1.ErrBadQuery
	}
	if c.InputSequence <= lease.sequence {
		return "", v1.ErrConflict
	}
	velocity := c.Vector
	if length := math.Hypot(velocity.X, velocity.Y); length > 0 {
		velocity.X *= keyboardMovementSpeed / length
		velocity.Y *= keyboardMovementSpeed / length
	}
	if velocity != lease.velocity {
		if err := s.applyKeyboardVelocity(ctx, lease.operation+"-"+strconv.FormatUint(uint64(c.InputSequence), 10), velocity); err != nil {
			return "", err
		}
	}
	lease.velocity, lease.sequence = velocity, c.InputSequence
	lease.deadline = time.Now().Add(keyboardLeaseDuration)
	return "", nil
}

func keyboardAxis(n float64) bool { return n == -1 || n == 0 || n == 1 }

func (s *run) applyKeyboardVelocity(ctx context.Context, id string, velocity foundation.Vec2) error {
	// Each actual velocity transition gets a distinct Runtime operation. A
	// renewal of the same held direction leaves the Runtime state untouched.
	return s.mmo.Input(ctx, s.Actor, profile.InputRequest{ID: id, Velocity: velocity})
}

func (s *run) stopKeyboard(ctx context.Context) error {
	if s.keyboard.velocity != (foundation.Vec2{}) {
		if err := s.applyKeyboardVelocity(ctx, s.keyboard.operation+"-stop", foundation.Vec2{}); err != nil && !errors.Is(err, entity.ErrNotFound) {
			return err
		}
	}
	s.clearKeyboard()
	return nil
}

func (s *run) clearKeyboard() {
	if s.keyboard != nil {
		s.keyboard.timer.Stop()
		s.keyboard = nil
	}
}

func (r *Runner) expireKeyboard(s *run, lease *keyboardMovement) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.current != s || s.keyboard != lease {
		return
	}
	if r.root.Err() != nil {
		s.clearKeyboard()
		return
	}
	select {
	case <-s.done:
		s.clearKeyboard()
		return
	default:
	}
	if remaining := time.Until(lease.deadline); remaining > 0 {
		lease.timer.Reset(remaining)
		return
	}
	ctx, cancel := context.WithTimeout(r.root, 200*time.Millisecond)
	defer cancel()
	if err := s.stopKeyboard(ctx); err != nil {
		slog.Warn("studio keyboard movement stop will retry", "instance", s.InstanceID, "error", err)
		lease.timer.Reset(200 * time.Millisecond)
	}
}
