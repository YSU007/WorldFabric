package simulation

import (
	"errors"
	"fmt"
	"time"

	"distributed_world_engine/engine/entity"
)

const (
	MaxPlanIDBytes    = 96
	MaxPlanGroupBytes = 32
	MaxPlanTimers     = 128
)

var ErrPlan = errors.New("invalid simulation plan")

// Mode selects which boundaries advance the logical clock.
type Mode string

const (
	FixedTick   Mode = "fixed"
	EventDriven Mode = "event"
	Hybrid      Mode = "hybrid"
)

func (m Mode) Valid() bool {
	return m == FixedTick || m == EventDriven || m == Hybrid
}

// TimedCommand applies a command at an absolute time. The execution policy
// determines whether the command runs at the deadline or the next fixed tick.
type TimedCommand struct {
	At      time.Time      `json:"at"`
	Command entity.Command `json:"command"`
}

// Plan atomically applies Command and replaces Group's timers for the target
// entity. An empty Timers slice clears the group's pending timers. Elapsed
// deadlines remain due after the patch and group replacement commit.
type Plan struct {
	ID      string         `json:"id"`
	Group   string         `json:"group"`
	Command entity.Command `json:"command"`
	Timers  []TimedCommand `json:"timers"`
}

func (p Plan) Validate() error {
	if !planName(p.ID, MaxPlanIDBytes) || !planName(p.Group, MaxPlanGroupBytes) || len(p.Timers) > MaxPlanTimers {
		return ErrPlan
	}
	if !patchCommand(p.Command) {
		return fmt.Errorf("%w: initial command must patch a component", ErrPlan)
	}
	if err := p.Command.Validate(); err != nil {
		return errors.Join(ErrPlan, err)
	}
	var previous time.Time
	for i, timer := range p.Timers {
		at := timer.At.UTC()
		if at.IsZero() || at.Year() < 0 || at.Year() > 9999 || (i > 0 && !at.After(previous)) {
			return fmt.Errorf("%w: timer %d: %w", ErrPlan, i, ErrDeadline)
		}
		if timer.Command.Target != p.Command.Target || (timer.Command.Kind != entity.Move && !patchCommand(timer.Command)) {
			return fmt.Errorf("%w: invalid target or kind at timer %d", ErrPlan, i)
		}
		if err := timer.Command.Validate(); err != nil {
			return errors.Join(ErrPlan, err)
		}
		previous = at
	}
	return nil
}

func patchCommand(command entity.Command) bool {
	return command.Kind == entity.SetComponent || command.Kind == entity.MoveAndSetComponent
}

func planName(name string, limit int) bool {
	if len(name) == 0 || len(name) > limit {
		return false
	}
	for i := range len(name) {
		c := name[i]
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '-' && c != '_' && c != '.' {
			return false
		}
	}
	return true
}
