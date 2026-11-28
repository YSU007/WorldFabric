package authority

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

func TestEventDeadlineKeyBoundaries(t *testing.T) {
	cases := []eventDeadline{
		{at: time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC), entity: 1},
		{at: time.Unix(-1, 999_999_999), entity: 9},
		{at: time.Unix(0, 0), entity: 1},
		{at: time.Unix(0, 0), entity: 16},
		{at: time.Unix(0, 0), entity: math.MaxUint64},
		{at: time.Unix(0, 1), entity: 1},
		{at: time.Unix(1, 0), entity: 1},
		{at: time.Date(9999, 12, 31, 23, 59, 59, 999_999_999, time.UTC), entity: math.MaxUint64},
	}
	var previous string
	for _, input := range cases {
		key, err := encodeEventDeadline(input)
		if err != nil || len(key) != eventDeadlineKeyWidth || key <= previous {
			t.Fatalf("encoding out of order or malformed: time=%s id=%d key=%q previous=%q err=%v",
				input.at, input.entity, key, previous, err)
		}
		decoded, err := decodeEventDeadline(key)
		if err != nil || !decoded.at.Equal(input.at) || decoded.at.Location() != time.UTC || decoded.entity != input.entity {
			t.Fatalf("round trip lost timestamp or ID: want=%+v got=%+v error=%v", input, decoded, err)
		}
		previous = key
	}

	at := time.Date(1970, 1, 1, 1, 0, 0, 0, time.FixedZone("one-hour-offset", 3600))
	offset, err := encodeEventDeadline(eventDeadline{at: at, entity: 1})
	utc, utcErr := encodeEventDeadline(eventDeadline{at: at.UTC(), entity: 1})
	if err != nil || utcErr != nil || offset != utc {
		t.Fatalf("same instant produced different keys: %q %q %v %v", offset, utc, err, utcErr)
	}
	for _, input := range []eventDeadline{
		{at: at},
		{entity: 1},
		{at: time.Date(-1, 1, 1, 0, 0, 0, 0, time.UTC), entity: 1},
		{at: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC), entity: 1},
	} {
		if key, err := encodeEventDeadline(input); key != "" || !errors.Is(err, errEventDeadlineIndex) {
			t.Fatalf("encoded invalid deadline: key=%q err=%v", key, err)
		}
	}
}

func TestEventDeadlineRejectsMalformedKey(t *testing.T) {
	valid, err := encodeEventDeadline(eventDeadline{at: time.Unix(-1, 1), entity: 1})
	if err != nil {
		t.Fatal(err)
	}
	secondsOutsideJSON := time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC).Unix()
	for _, malformed := range []string{
		"", valid[:39], valid + "0", strings.ToUpper(valid),
		"g" + valid[1:], valid[:16] + "ffffffff" + valid[24:], valid[:24] + strings.Repeat("0", 16),
		fmt.Sprintf("%016x%s", uint64(secondsOutsideJSON)^(uint64(1)<<63), valid[16:]),
		strings.Repeat("f", 16) + valid[16:],
	} {
		if _, err := decodeEventDeadline(malformed); !errors.Is(err, errEventDeadlineIndex) {
			t.Fatalf("decoded malformed key: %q err=%v", malformed, err)
		}
	}
}

func TestEventDeadlineKeyOrderProperty(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	minimum := time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC).Unix()
	maximum := time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC).Unix()
	next := func() eventDeadline {
		at := time.Unix(minimum+rng.Int63n(maximum-minimum+1), rng.Int63n(1_000_000_000))
		if at.IsZero() {
			at = at.Add(time.Nanosecond)
		}
		return eventDeadline{at: at, entity: foundation.EntityID(max(rng.Uint64(), 1))}
	}
	for i := 0; i < 512; i++ {
		a, b := next(), next()
		if i%4 == 0 {
			b.at = a.at
		}
		suffixA, errA := encodeEventDeadline(a)
		suffixB, errB := encodeEventDeadline(b)
		if errA != nil || errB != nil {
			t.Fatalf("failed to encode valid pair: %v %v", errA, errB)
		}
		order := a.at.Compare(b.at)
		if order == 0 {
			order = cmp.Compare(a.entity, b.entity)
		}
		if cmp.Compare(suffixA, suffixB) != order {
			t.Fatalf("lexical order diverged: %+v %q vs %+v %q", a, suffixA, b, suffixB)
		}
	}
}

func TestEventDeadlineMembershipByMigrationStage(t *testing.T) {
	original := time.Unix(100, 0).UTC()
	row := Record{
		Authority: mesh.Authority{Node: "owner", Incarnation: "new", Entity: 42},
		Timers:    []Timer{{At: original.Add(time.Hour)}, {At: original}, {At: original}},
	}
	due := eventWorkMembership{
		deadlineOwner: "owner", deadline: eventDeadline{at: original, entity: 42},
	}
	owner := eventWorkMembership{recovery: [2]foundation.NodeID{"owner"}}
	both := eventWorkMembership{recovery: [2]foundation.NodeID{"owner", "next"}}
	cases := []struct {
		stage Stage
		want  eventWorkMembership
	}{
		{stage: "", want: due},
		{stage: Preparing, want: owner},
		{stage: Frozen, want: owner},
		{stage: Transferring, want: owner},
		{stage: TargetReady, want: both},
		{stage: Committing, want: both},
		{stage: Recovering, want: both},
		{stage: Committed, want: due},
		{stage: Forwarding, want: due},
		{stage: Aborted, want: due},
	}
	for _, tc := range cases {
		t.Run(string(tc.stage), func(t *testing.T) {
			current := row
			if tc.stage != "" {
				current.Migration = &Migration{
					Stage: tc.stage, Source: mesh.Identity{Node: "owner", Incarnation: "old"},
					Target: mesh.Identity{Node: "next", Incarnation: "first"},
					Timers: []Timer{{At: original.Add(-time.Hour)}}, // Proposed list is never authoritative here.
				}
			}
			got, err := classifyEventWork(current)
			if err != nil || got != tc.want {
				t.Fatalf("stage %s membership = %+v, %v, want %+v", tc.stage, got, err, tc.want)
			}
			current.Timers = nil
			got, err = classifyEventWork(current)
			want := eventWorkMembership{recovery: tc.want.recovery}
			if err != nil || got != want {
				t.Fatalf("timerless stage %s membership = %+v, %v, want %+v", tc.stage, got, err, want)
			}
			current.Deleted = true
			got, err = classifyEventWork(current)
			if err != nil || got != (eventWorkMembership{}) {
				t.Fatalf("tombstone retained work membership: %+v, %v", got, err)
			}
		})
	}
	// A terminal row can be reassigned again by topology or standby
	// recovery while retaining its last migration for status inspection.
	row.Authority.Node = "replacement"
	row.Migration = &Migration{
		Stage: Committed, Source: mesh.Identity{Node: "owner"}, Target: mesh.Identity{Node: "next"},
	}
	got, err := classifyEventWork(row)
	if err != nil || got.deadlineOwner != "replacement" || got.deadline != due.deadline || got.recovery != ([2]foundation.NodeID{}) {
		t.Fatalf("terminal membership relied on historical source or target: %+v, %v", got, err)
	}
}

func TestEventDeadlineMembershipFailsClosed(t *testing.T) {
	row := Record{Authority: mesh.Authority{Node: "owner", Entity: 1}}
	check := func() {
		t.Helper()
		got, err := classifyEventWork(row)
		if !errors.Is(err, errEventDeadlineIndex) || got != (eventWorkMembership{}) {
			t.Fatalf("invalid canonical record produced membership: %+v, %v, row=%+v", got, err, row)
		}
	}
	row.Migration = &Migration{Stage: Active}
	check()
	row.Migration.Stage = Stage("unknown")
	check()
	row.Migration = &Migration{Stage: Preparing, Source: mesh.Identity{Node: "unexpected"}}
	check()
	row.Migration = &Migration{Stage: TargetReady, Source: mesh.Identity{Node: "owner"}, Target: mesh.Identity{Node: "owner"}}
	check()
	row.Migration = nil
	row.Timers = []Timer{{At: time.Unix(10, 0)}, {}}
	check()
}
