package authority

import (
	"context"
	"errors"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/protocol/mesh"
)

type stateEventStore struct {
	authoritykv.Store
	loseAcknowledgement bool
}

func (s *stateEventStore) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	applied, err := s.Store.Transact(ctx, checks, writes)
	if err == nil && applied && s.loseAcknowledgement {
		s.loseAcknowledgement = false
		return false, authoritykv.ErrResultUnknown
	}
	return applied, err
}

func TestDurableStateEventFollowsTheWriteAcknowledgement(t *testing.T) {
	ctx := context.Background()
	backend := &stateEventStore{Store: authoritykv.NewMemory()}
	store, err := New(backend, "state-events")
	if err != nil {
		t.Fatal(err)
	}
	member := mesh.Member{Node: "west", Cell: "west", Incarnation: "west-1", Endpoint: "http://localhost:10001"}
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	owner := memberIdentity(member)
	start, err := store.Create(ctx, owner, entity.Spec{Kind: "unit"})
	if err != nil {
		t.Fatal(err)
	}
	journal := store.EnableLifecycleEvents()
	next := start.State
	next.Position.X++
	next.Version++
	next.ViewVersion++
	after, err := store.Commit(ctx, owner, start, Update{State: next})
	if err != nil {
		t.Fatal(err)
	}
	filter := runtimeevents.Filter{Entity: start.State.ID, Type: runtimeevents.EntityChanged}
	page := journal.Read(runtimeevents.Cursor{}, 5, filter)
	if len(page.Events) != 1 || page.Events[0].PreviousVersion != start.State.Version ||
		page.Events[0].Version != after.State.Version || page.Events[0].Revision != 0 {
		t.Fatalf("expected the committed state without an unavailable transaction revision: %+v", page)
	}

	backend.loseAcknowledgement = true
	next = after.State
	next.Position.X++
	next.Version++
	next.ViewVersion++
	if _, err := store.Commit(ctx, owner, after, Update{State: next}); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("expected an unacknowledged write: %v", err)
	}
	committed, err := store.Get(ctx, start.State.ID)
	if err != nil || committed.State.Version != next.Version {
		t.Fatalf("test did not create an ambiguous acknowledgement: %+v %v", committed.State, err)
	}
	gap := journal.Read(page.Next, 5, filter)
	if !gap.Dropped || len(gap.Events) != 0 || gap.Next.Dropped != page.Next.Dropped+1 {
		t.Fatalf("expected a capture gap and no fabricated state event: %+v", gap)
	}
}
