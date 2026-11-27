package meshnode

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type tickKV struct {
	authoritykv.Store
	hook func(context.Context, []authoritykv.Check, []authoritykv.Write) (bool, error)
}

func (kv *tickKV) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	if kv.hook != nil {
		hook := kv.hook
		kv.hook = nil
		return hook(ctx, checks, writes)
	}
	return kv.Store.Transact(ctx, checks, writes)
}

func tickMover(t *testing.T, n *Node) authority.Record {
	t.Helper()
	spec := entity.Spec{Kind: "mover", Velocity: foundation.Vec2{X: 1}}
	got, err := n.store.Create(context.Background(), n.identity(), spec)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func readTickMover(t *testing.T, n *Node, id foundation.EntityID) authority.Record {
	t.Helper()
	got, err := n.store.Get(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestDurableTickUnknownBatchResultDoesNotReplay(t *testing.T) {
	ctx := context.Background()
	kv := &tickKV{Store: authoritykv.NewMemory()}
	n := newTickFixture(t, kv)
	a := tickMover(t, n)
	b := tickMover(t, n)
	kv.hook = func(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
		if len(writes) != 2 {
			t.Fatalf("expected one two-row batch, wrote %d records", len(writes))
		}
		ok, err := kv.Store.Transact(ctx, checks, writes)
		if !ok || err != nil {
			t.Fatalf("expected applied but unacknowledged transaction, got %v %v", ok, err)
		}
		return false, authoritykv.ErrResultUnknown
	}
	if err := n.tick(ctx); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("tick error %v", err)
	}
	for _, before := range []authority.Record{a, b} {
		stored := readTickMover(t, n, before.Authority.Entity)
		if stored.State.Position.X != .001 || stored.State.Version != 2 {
			t.Fatalf("first step must apply exactly once: %+v", stored)
		}
		if n.known[stored.Authority.Entity].revision >= stored.Revision {
			t.Fatalf("unconfirmed state published: %+v", stored)
		}
	}
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	for _, before := range []authority.Record{a, b} {
		next := readTickMover(t, n, before.Authority.Entity)
		if next.State.Position.X != .002 || next.State.Version != 3 || n.known[next.Authority.Entity].revision != next.Revision {
			t.Fatalf("new tick advanced reconciled state exactly once: %+v", next)
		}
	}
}

func TestDurableTickSplitsStaleRows(t *testing.T) {
	ctx := context.Background()
	kv := &tickKV{Store: authoritykv.NewMemory()}
	n := newTickFixture(t, kv)
	a := tickMover(t, n)
	b := tickMover(t, n)
	kv.hook = func(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
		state, err := entity.Restore(a.State)
		if err != nil {
			t.Fatal(err)
		}
		if err := state.Apply(entity.Command{Target: a.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 3}}); err != nil {
			t.Fatal(err)
		}
		if _, err := n.store.Commit(ctx, n.identity(), a, authority.Update{State: state.Snapshot()}); err != nil {
			t.Fatal(err)
		}
		return kv.Store.Transact(ctx, checks, writes)
	}
	if err := n.tick(ctx); !errors.Is(err, authority.ErrConflict) {
		t.Fatalf("tick conflict missing: %v", err)
	}
	if current := readTickMover(t, n, a.Authority.Entity); current.State.Position.X != 0 || current.State.Velocity.X != 3 || current.State.Version != 2 {
		t.Fatalf("stale row changed after comparison failure: %+v", current)
	}
	if current := readTickMover(t, n, b.Authority.Entity); current.State.Position.X != .001 || current.State.Version != 2 {
		t.Fatalf("unaffected row did not progress: %+v", current)
	}
}

func TestDurableTickFiresTimersBeforeMotion(t *testing.T) {
	ctx := context.Background()
	n := newTickFixture(t, authoritykv.NewMemory())
	a, b, c := tickMover(t, n), tickMover(t, n), tickMover(t, n)
	due := authority.Timer{ID: "now", At: time.Now().Add(-time.Second), Command: entity.Command{
		Target: b.Authority.Entity, Kind: entity.Move, Vector: foundation.Vec2{X: 5},
	}}
	future := authority.Timer{ID: "later", At: time.Now().Add(time.Hour), Command: entity.Command{
		Target: b.Authority.Entity, Kind: entity.Move, Vector: foundation.Vec2{X: 8},
	}}
	if _, err := n.store.Commit(ctx, n.identity(), b, authority.Update{State: b.State, Timers: []authority.Timer{future, due}}); err != nil {
		t.Fatal(err)
	}
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	for _, other := range []authority.Record{a, c} {
		if got := readTickMover(t, n, other.Authority.Entity); got.State.Position.X != .001 || got.State.Version != 2 {
			t.Fatalf("neighbor motion missing: %+v", got)
		}
	}
	after := readTickMover(t, n, b.Authority.Entity)
	if after.State.Position.X != 5.001 || after.State.Version != 3 || len(after.Timers) != 1 || after.Timers[0].ID != future.ID {
		t.Fatalf("timer did not commit before motion: %+v", after)
	}
	key, err := operationKey("fire:", due.ID, due.Command)
	if err != nil {
		t.Fatal(err)
	}
	if found, err := n.store.LookupReceipt(ctx, b.Authority.Entity, *key); err != nil || !found {
		t.Fatalf("timer receipt = %v %v", found, err)
	}
}

type tickTransactionCounter struct {
	authoritykv.RevisionStore
	writes []int
}

func (kv *tickTransactionCounter) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	kv.writes = append(kv.writes, len(writes))
	return kv.RevisionStore.TransactRevision(ctx, checks, writes)
}

func TestDurableTickSubmitsOnlyBoundedTransactions(t *testing.T) {
	ctx := context.Background()
	kv := &tickTransactionCounter{RevisionStore: authoritykv.NewMemory()}
	n := newTickFixture(t, kv)
	const movers = 2*authority.MaxMotionBatch + 1
	for range movers {
		tickMover(t, n)
	}
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(kv.writes, []int{authority.MaxMotionBatch, authority.MaxMotionBatch, 1}) {
		t.Fatalf("wrote batch sizes %v", kv.writes)
	}
	for id := foundation.EntityID(1); id <= movers; id++ {
		committed := readTickMover(t, n, id)
		if committed.State.Position.X != .001 || committed.State.Version != 2 || n.known[id].revision != committed.Revision {
			t.Fatalf("invalid committed or projected row %d: %+v", id, committed)
		}
	}
}

func TestActivationWaitsForDestinationMotionBatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kv := &tickKV{Store: authoritykv.NewMemory()}
	n := newTickFixture(t, kv)
	src := mesh.Member{Node: "west", Cell: "west", Incarnation: "first", Endpoint: "http://localhost:8080"}
	source := mesh.Identity{Node: src.Node, Incarnation: src.Incarnation}
	if err := n.store.Attach(ctx, src); err != nil {
		t.Fatal(err)
	}
	bounds := n.config.Bounds
	next, err := n.store.ApplyTopology(ctx, mesh.TopologyPlan{
		ID: "split", ExpectedVersion: 1, Assignments: []mesh.Assignment{
			{Node: src.Node, Cell: src.Cell, Bounds: foundation.Bounds{Min: bounds.Min, Max: foundation.Vec2{Y: bounds.Max.Y}}},
			{Node: n.member.Node, Cell: n.member.Cell, Bounds: foundation.Bounds{Min: foundation.Vec2{Y: bounds.Min.Y}, Max: bounds.Max}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	start, err := n.store.Create(ctx, source, entity.Spec{
		Kind: "transfer", Position: foundation.Vec2{X: -1}, Velocity: foundation.Vec2{X: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	id := start.Authority.Entity
	state, err := entity.Restore(start.State)
	if err != nil {
		t.Fatal(err)
	}
	if err := state.Apply(entity.Command{Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: 1}}); err != nil {
		t.Fatal(err)
	}
	request := authority.Migration{
		ID: "transfer", GeometryVersion: next.EffectiveGeometryVersion(), Target: n.identity(), TargetCell: n.member.Cell, Destination: state.Snapshot(),
	}
	if _, err := n.store.Begin(ctx, source, start, request); err != nil {
		t.Fatal(err)
	}
	for _, stage := range []authority.Stage{authority.Frozen, authority.Transferring, authority.TargetReady, authority.Committing, authority.Committed} {
		who := source
		if stage == authority.TargetReady {
			who = n.identity()
		}
		if _, err := n.store.Advance(ctx, who, id, request.ID, stage); err != nil {
			t.Fatal(err)
		}
	}

	batchSent := make(chan struct{})
	continueBatch := make(chan struct{})
	defer closeUnlessClosed(continueBatch)
	kv.hook = func(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
		close(batchSent)
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-continueBatch:
			return kv.Store.Transact(ctx, checks, writes)
		}
	}
	ticked := make(chan error, 1)
	go func() { ticked <- n.tick(ctx) }()
	select {
	case <-batchSent:
	case <-ctx.Done():
		t.Fatal("did not reach the destination motion transaction")
	}
	activated := make(chan error, 1)
	go func() {
		activated <- n.acceptActivation(ctx, mesh.MigrationNotice{Entity: id, MigrationID: request.ID})
	}()
	select {
	case err := <-activated:
		t.Fatalf("activation finished before the destination motion batch: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(continueBatch)
	if err := <-ticked; err != nil {
		t.Fatalf("motion failed: %v", err)
	}
	if err := <-activated; err != nil {
		t.Fatalf("activation failed: %v", err)
	}
	got := readTickMover(t, n, id)
	if got.Migration.Stage != authority.Forwarding || got.State.Position.X != 1.001 || got.State.Version != 3 {
		t.Fatalf("destination must execute one motion and retain Forwarding: %+v", got)
	}
}

func closeUnlessClosed(signal chan struct{}) {
	select {
	case <-signal:
	default:
		close(signal)
	}
}
