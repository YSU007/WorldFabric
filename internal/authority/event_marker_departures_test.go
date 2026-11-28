package authority

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestEventMarkerDepartureProbeBudget(t *testing.T) {
	ctx := context.Background()
	store, index, source, target := eventMarkerDepartureFixture(t)
	rows := make([]Record, 0, maxEventMarkerDepartureProbes+1)
	for range cap(rows) {
		rows = append(rows, createAt(t, store, source, 2))
	}
	if _, _, _, err := index.ListForMarkerDeltaEventTick(ctx, source); err != nil {
		t.Fatal(err)
	}
	for i, row := range rows {
		moved := eventMarkerMove(t, store, source, target, row, fmt.Sprintf("depart-%d", i), "east", 12)
		index.NoteEventMarkerDeparture(source.Node, moved)
		index.NoteEventMarkerDeparture(source.Node, moved)
	}
	work, _, stats, err := index.ListForMarkerDeltaEventTick(ctx, source)
	if err != nil || len(work.Indexed) != 0 || stats.MarkerDepartureChecks != maxEventMarkerDepartureProbes ||
		stats.MarkerDeparturesProvedAbsent != maxEventMarkerDepartureProbes || stats.MarkerDeltaFallbacks != 1 {
		t.Fatalf("excess departures must refresh the complete inventory: rows=%d stats=%+v err=%v", len(work.Indexed), stats, err)
	}
}

func TestEventMarkerDepartureProofAndUnknownReplacement(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name     string
		returned bool
		unknown  bool
	}{
		{name: "confirmed departure"},
		{name: "departed and returned before sampling", returned: true},
		{name: "unwitnessed deletion balanced by creation", unknown: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, index, source, target := eventMarkerDepartureFixture(t)
			first := createAt(t, store, source, 2)
			second := createAt(t, store, source, 3)
			id, other := first.Authority.Entity, second.Authority.Entity
			if _, _, _, err := index.ListForMarkerDeltaEventTick(ctx, source); err != nil {
				t.Fatal(err)
			}
			moved := eventMarkerMove(t, store, source, target, first, "out", "east", 12)
			index.NoteEventMarkerDeparture(source.Node, moved)
			want := []foundation.EntityID{other}
			absent, full := 1, 0
			var returned Record
			if tc.returned {
				returned = eventMarkerMove(t, store, target, source, moved, "back", "west", 2)
				want, absent = []foundation.EntityID{id, other}, 0
			}
			if tc.unknown {
				if _, err := store.Commit(ctx, source, second, Update{State: second.State, Deleted: true}); err != nil {
					t.Fatal(err)
				}
				replaced := createAt(t, store, source, 3)
				want, full = []foundation.EntityID{replaced.Authority.Entity}, 1
			}
			work, controls, stats, err := index.ListForMarkerDeltaEventTick(ctx, source)
			if err != nil || controls == nil || !slices.Equal(work.Indexed, want) ||
				stats.MarkerDepartureChecks != 1 || stats.MarkerDeparturesProvedAbsent != absent ||
				stats.MarkerDeltaFallbacks != full || stats.MarkerDeltaProofs != 1-full ||
				stats.FullMarkerRows != len(want)*full {
				t.Fatalf("unexpected inventory %v, expected %v; stats=%+v err=%v", work.Indexed, want, stats, err)
			}
			if _, _, err := controls.Topology(ctx, false); err != nil {
				t.Fatalf("departure rows polluted topology controls: %v", err)
			}
			if tc.returned && (work.Records[0].Authority != returned.Authority || work.Records[0].Fencing != returned.Fencing ||
				work.Records[0].Revision != returned.Revision || work.Records[0].Authority.Epoch != first.Authority.Epoch+2) {
				t.Fatal("stale departure hint removed or replaced the returned authority")
			}
		})
	}
}

func eventMarkerDepartureFixture(t *testing.T) (*Store, *WorkIndex, mesh.Identity, mesh.Identity) {
	t.Helper()
	ctx := context.Background()
	store, err := New(authoritykv.NewMemory(), "event-marker-departure")
	if err != nil {
		t.Fatal(err)
	}
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	source := testMember("one", "west", "departure-west")
	target := testMember("two", "east", "departure-east")
	for _, member := range []mesh.Member{source, target} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.EnsureTopology(ctx, topologyBounds, topologyAssignments(10, source.Node)); err != nil {
		t.Fatal(err)
	}
	return store, index, memberIdentity(source), memberIdentity(target)
}

func eventMarkerMove(t *testing.T, store *Store, source, target mesh.Identity, current Record,
	migrationID string, cell foundation.CellID, x float64,
) Record {
	t.Helper()
	request := Migration{ID: migrationID, Target: target, TargetCell: cell, GeometryVersion: 1,
		Destination: moving(current.State, x)}
	if _, err := store.Begin(context.Background(), source, current, request); err != nil {
		t.Fatal(err)
	}
	id := current.Authority.Entity
	advance(t, store, source, id, migrationID, Frozen)
	advance(t, store, source, id, migrationID, Transferring)
	advance(t, store, target, id, migrationID, TargetReady)
	advance(t, store, source, id, migrationID, Committing)
	return advance(t, store, source, id, migrationID, Committed)
}
