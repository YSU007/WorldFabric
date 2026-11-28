package authority

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"time"

	"distributed_world_engine/engine/foundation"
)

const eventDeadlineKeyWidth = 40

var errEventDeadlineIndex = errors.New("invalid event deadline index evidence")

type eventDeadline struct {
	at     time.Time
	entity foundation.EntityID
}

// Encode a key suffix that sorts chronologically and then by entity ID.
// UnixNano cannot represent the full range of persisted JSON timestamps.
func encodeEventDeadline(deadline eventDeadline) (string, error) {
	if deadline.entity == 0 || !validEventDeadlineTime(deadline.at) {
		return "", errEventDeadlineIndex
	}
	var raw [eventDeadlineKeyWidth / 2]byte
	binary.BigEndian.PutUint64(raw[:8], uint64(deadline.at.Unix())^(uint64(1)<<63))
	binary.BigEndian.PutUint32(raw[8:12], uint32(deadline.at.Nanosecond()))
	binary.BigEndian.PutUint64(raw[12:], uint64(deadline.entity))
	return hex.EncodeToString(raw[:]), nil
}

func decodeEventDeadline(suffix string) (eventDeadline, error) {
	if len(suffix) != eventDeadlineKeyWidth {
		return eventDeadline{}, errEventDeadlineIndex
	}
	var raw [eventDeadlineKeyWidth / 2]byte
	if _, err := hex.Decode(raw[:], []byte(suffix)); err != nil || hex.EncodeToString(raw[:]) != suffix {
		return eventDeadline{}, errEventDeadlineIndex
	}
	seconds := int64(binary.BigEndian.Uint64(raw[:8]) ^ (uint64(1) << 63))
	nanoseconds := binary.BigEndian.Uint32(raw[8:12])
	id := foundation.EntityID(binary.BigEndian.Uint64(raw[12:]))
	if nanoseconds >= 1_000_000_000 || id == 0 {
		return eventDeadline{}, errEventDeadlineIndex
	}
	at := time.Unix(seconds, int64(nanoseconds)).UTC()
	if at.Unix() != seconds || !validEventDeadlineTime(at) {
		return eventDeadline{}, errEventDeadlineIndex
	}
	return eventDeadline{at: at, entity: id}, nil
}

func validEventDeadlineTime(at time.Time) bool {
	year := at.UTC().Year()
	// Match the canonical timer's nonzero UTC JSON timestamp domain.
	return !at.IsZero() && year >= 0 && year <= 9999
}

type eventWorkMembership struct {
	deadlineOwner foundation.NodeID
	deadline      eventDeadline
	recovery      [2]foundation.NodeID // source first, then eligible target
}

// classifyEventWork derives secondary membership from a canonical record.
// The keys would only nominate candidates. The current row and fences would
// still decide whether a process can settle a timer or resume a handoff.
func classifyEventWork(row Record) (eventWorkMembership, error) {
	var work eventWorkMembership
	if row.Deleted {
		return work, nil
	}
	id, owner := row.Authority.Entity, row.Authority.Node
	if id == 0 || !validName(string(owner)) {
		return work, errEventDeadlineIndex
	}
	if m := row.Migration; m != nil {
		switch m.Stage {
		case Preparing, Frozen, Transferring:
			if m.Source.Node != owner {
				return work, errEventDeadlineIndex
			}
			work.recovery[0] = owner
			return work, nil
		case TargetReady, Committing, Recovering:
			if m.Source.Node != owner || !validName(string(m.Target.Node)) || m.Target.Node == owner {
				return work, errEventDeadlineIndex
			}
			work.recovery = [2]foundation.NodeID{owner, m.Target.Node}
			return work, nil
		case Committed, Forwarding, Aborted:
			// Terminal metadata can name an older incarnation or owner
			// after recovery or topology changes. Use the canonical owner.
		default:
			return work, errEventDeadlineIndex
		}
	}

	var earliest time.Time
	for _, timer := range row.Timers {
		if !validEventDeadlineTime(timer.At) {
			return eventWorkMembership{}, errEventDeadlineIndex
		}
		if earliest.IsZero() || timer.At.Before(earliest) {
			earliest = timer.At
		}
	}
	if !earliest.IsZero() {
		// Equal deadlines share the same candidate key. DueTimerIndex
		// selects the exact (At, Group, ID) in the current record.
		work.deadlineOwner = owner
		work.deadline = eventDeadline{at: earliest.UTC(), entity: id}
	}
	return work, nil
}
