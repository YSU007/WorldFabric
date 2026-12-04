package authority

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"
	"unicode/utf8"

	"distributed_world_engine/engine/entity"
)

// DueTimerIndex selects the next deadline and stable group/ID ordering for a
// single lane cutoff. A negative result means the record has no due timer.
func (r Record) DueTimerIndex(cutoff time.Time) int {
	due := -1
	for i, timer := range r.Timers {
		if timer.At.After(cutoff) {
			continue
		}
		if due < 0 {
			due = i
			continue
		}
		best := r.Timers[due]
		if timer.At.Before(best.At) || (timer.At.Equal(best.At) &&
			(timer.Group < best.Group || (timer.Group == best.Group && timer.ID < best.ID))) {
			due = i
		}
	}
	return due
}

// FiringKey identifies the durable operation for this timer command. The
// existing ordinary/plan namespaces and command encoding are shared by all
// firing paths and the authoritative handoff check.
func (timer Timer) FiringKey() (CommandKey, error) {
	if len(timer.ID) == 0 || len(timer.ID) > 96 || !utf8.ValidString(timer.ID) || strings.TrimSpace(timer.ID) != timer.ID {
		return CommandKey{}, entity.ErrInvalid
	}
	encoded, err := json.Marshal(timer.Command)
	if err != nil {
		return CommandKey{}, err
	}
	hash := sha256.Sum256(encoded)
	return CommandKey{ID: timer.firingID(), Digest: hex.EncodeToString(hash[:])}, nil
}

func (timer Timer) firingID() string {
	if timer.Group != "" {
		return "fire-plan:" + timer.Group + ":" + timer.ID
	}
	return "fire:" + timer.ID
}

func matchesDueTimerTransfer(current Record, request Migration, cutoff time.Time) bool {
	due := current.DueTimerIndex(cutoff)
	if due < 0 || request.TargetCell == current.Authority.Cell {
		return false
	}
	timer := current.Timers[due]
	if !timer.Command.Moves() || !equalCommand(timer.Command, *request.Effect) ||
		len(request.Timers) != len(current.Timers)-1 ||
		!sameTimers(current.Timers[:due], request.Timers[:due]) ||
		!sameTimers(current.Timers[due+1:], request.Timers[due:]) {
		return false
	}
	key, err := timer.FiringKey()
	if err != nil || key != *request.Key {
		return false
	}
	run, err := entity.Restore(current.State)
	if err != nil || run.Apply(timer.Command) != nil {
		return false
	}
	destination := run.Snapshot()
	return destination.Version == request.Destination.Version && stateAdvances(destination, request.Destination)
}
