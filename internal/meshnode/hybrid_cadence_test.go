package meshnode

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

func TestHybridPassesRespectDueStateAfterCanonicalReread(t *testing.T) {
	for _, indexed := range []bool{false, true} {
		t.Run(fmt.Sprintf("indexed=%t", indexed), func(t *testing.T) {
			ctx := context.Background()
			n := newTickFixtureWithWorkIndex(t, authoritykv.NewMemory(), indexed)
			n.config.SimulationMode = simulation.Hybrid
			n.config.TickInterval = time.Second
			n.config.HybridEventInterval = 2 * time.Second
			n.config.EventLimit = 8
			held, free := tickMover(t, n), tickMover(t, n)
			patch := func(value string) entity.Command {
				return entity.Command{Target: held.Authority.Entity, Kind: entity.SetComponent, Key: "stage",
					Component: entity.Component{Public: true, Data: []byte(value)}}
			}
			cutoff := time.Now()
			plan := simulation.Plan{ID: "elapsed", Group: "hybrid-test", Command: patch("pending"),
				Timers: []simulation.TimedCommand{
					{At: cutoff.Add(-2 * time.Second), Command: patch("first")},
					{At: cutoff.Add(-time.Second), Command: patch("final")},
				},
			}
			if err := n.SubmitPlan(ctx, plan); err != nil {
				t.Fatal(err)
			}
			admitted := readTickMover(t, n, held.Authority.Entity)

			// The mover was classified before submission. The slow fallback
			// must honor the timeout after reading the current canonical row.
			job, err := n.runTickJob(ctx, held, cutoff, tickMotion)
			if err != nil || job.Revision != admitted.Revision {
				t.Fatalf("motion fallback used sampled velocity instead of timer-bearing row: %+v, %v", job, err)
			}
			if err := n.runTick(ctx, tickMotion); err != nil {
				t.Fatal(err)
			}
			waiting := readTickMover(t, n, held.Authority.Entity)
			freeStep := readTickMover(t, n, free.Authority.Entity)
			if waiting.Revision != admitted.Revision || len(waiting.Timers) != 2 ||
				freeStep.State.Position != (foundation.Vec2{X: 1}) {
				t.Fatalf("movement pass failed to isolate overdue entity: held=%+v free=%+v", waiting, freeStep)
			}

			stageSamples := func() uint64 {
				var count uint64
				for i := range n.load.tickStages[tickStageSample].buckets {
					count += n.load.tickStages[tickStageSample].buckets[i].Load()
				}
				return count
			}
			before := stageSamples()
			for range 2 {
				if err := n.runTick(ctx, tickEvents); err != nil {
					t.Fatal(err)
				}
			}
			settled := readTickMover(t, n, held.Authority.Entity)
			if len(settled.Timers) != 0 || string(settled.State.Components["stage"].Data) != "final" ||
				settled.State.Version != admitted.State.Version+2 || settled.State.Position != held.State.Position ||
				readTickMover(t, n, free.Authority.Entity).Revision != freeStep.Revision {
				t.Fatalf("event polls integrated movement or settled out of order: %+v", settled)
			}
			if stageSamples() != before {
				t.Fatal("event polls inflated movement Tick stage metrics")
			}
			var saw []string
			if _, err := n.store.ReplayJournal(ctx, admitted.Revision, func(entry authority.JournalEntry) error {
				if entry.Entity == held.Authority.Entity && entry.Effect != nil {
					saw = append(saw, string(entry.Effect.Component.Data))
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if len(saw) != 2 || saw[0] != "first" || saw[1] != "final" {
				t.Fatalf("event receipt order or cardinality changed: %v", saw)
			}

			if err := n.runTick(ctx, tickMotion); err != nil {
				t.Fatal(err)
			}
			moved := readTickMover(t, n, held.Authority.Entity)
			if moved.State.Position != (foundation.Vec2{X: 1}) || moved.State.Version != settled.State.Version+1 {
				t.Fatalf("post-event motion did not consume one fixed step: %+v", moved)
			}
		})
	}
}

func TestHybridRestartFencesBeforeSeparateTimerPass(t *testing.T) {
	ctx := context.Background()
	old := newTickFixture(t, authoritykv.NewMemory())
	old.config.SimulationMode = simulation.Hybrid
	old.config.TickInterval, old.config.HybridEventInterval = time.Second, 2*time.Second
	initial := tickMover(t, old)
	overdue := authority.Timer{ID: "restart", At: time.Now().UTC().Add(-time.Second), Command: entity.Command{
		Target: initial.Authority.Entity, Kind: entity.SetComponent, Key: "arrived",
		Component: entity.Component{Public: true, Data: []byte("yes")},
	}}
	pending, err := old.store.Commit(ctx, old.identity(), initial, authority.Update{
		State: initial.State, Timers: []authority.Timer{overdue},
	})
	if err != nil {
		t.Fatal(err)
	}

	member := old.member
	member.Incarnation = "replacement"
	if err := old.store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	replacement := &Node{
		config: old.config, member: member, store: old.store,
		known: make(map[foundation.EntityID]knownProjection), feed: meshreplica.NewFeed(member.Incarnation, 64),
	}
	replacement.topology.Store(old.topology.Load())
	if err := replacement.runTick(ctx, tickMotion); err != nil {
		t.Fatal(err)
	}
	recovered := readTickMover(t, replacement, initial.Authority.Entity)
	if recovered.Authority.Incarnation != member.Incarnation || recovered.Authority.Epoch != pending.Authority.Epoch+1 ||
		recovered.Fencing == pending.Fencing || recovered.State.Version != pending.State.Version ||
		recovered.State.Position != pending.State.Position || len(recovered.Timers) != 1 || recovered.Timers[0].ID != overdue.ID {
		t.Fatalf("motion pass mixed takeover, timer execution, or an early velocity step: %+v", recovered)
	}
	if _, err := old.store.Commit(ctx, old.identity(), pending, authority.Update{State: pending.State}); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("previous incarnation could still write: %v", err)
	}
	for range 2 {
		if err := replacement.runTick(ctx, tickEvents); err != nil {
			t.Fatal(err)
		}
	}
	fired := readTickMover(t, replacement, initial.Authority.Entity)
	if fired.Authority != recovered.Authority || fired.Fencing != recovered.Fencing || fired.State.Position != recovered.State.Position ||
		len(fired.Timers) != 0 || fired.State.Version != recovered.State.Version+1 || string(fired.State.Components["arrived"].Data) != "yes" {
		t.Fatalf("event poll failed to settle exactly once under the replacement fence: %+v", fired)
	}
	if err := replacement.runTick(ctx, tickMotion); err != nil {
		t.Fatal(err)
	}
	moved := readTickMover(t, replacement, initial.Authority.Entity)
	if moved.State.Position != (foundation.Vec2{X: 1}) || moved.Authority != fired.Authority || moved.Fencing != fired.Fencing {
		t.Fatalf("replacement did not integrate the first step after settling: %+v", moved)
	}
}

type pausedEventInventory struct {
	authoritykv.Store
	afterRead func(context.Context) error
}

func (s *pausedEventInventory) List(ctx context.Context, prefix string) ([]authoritykv.Value, error) {
	values, err := s.Store.List(ctx, prefix)
	if err != nil || s.afterRead == nil {
		return values, err
	}
	after := s.afterRead
	s.afterRead = nil
	return values, after(ctx)
}

func TestIndependentEventInventoryLetsUnrelatedCommandsPublish(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kv := &pausedEventInventory{Store: authoritykv.NewMemory()}
	n := newTickFixture(t, kv)
	n.config.SimulationMode, n.config.HybridEventInterval = simulation.Hybrid, time.Millisecond
	start := tickMover(t, n)
	if err := n.install(start); err != nil {
		t.Fatal(err)
	}

	sampled, release := make(chan struct{}), make(chan struct{})
	defer closeUnlessClosed(release)
	kv.afterRead = func(ctx context.Context) error {
		close(sampled)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	poll := make(chan error, 1)
	go func() { poll <- n.runTick(ctx, tickEvents) }()
	select {
	case <-sampled:
	case <-ctx.Done():
		t.Fatal("event inventory did not reach its paused read")
	}
	command := make(chan error, 1)
	go func() {
		_, err := n.Command(ctx, mesh.CommandRequest{ID: "outside-event-inventory", Command: entity.Command{
			Target: start.Authority.Entity, Kind: entity.SetComponent, Key: "stage",
			Component: entity.Component{Public: true, Data: []byte("newer")},
		}})
		command <- err
	}()
	select {
	case err := <-command:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("an event-only inventory held the movement write barrier across storage I/O")
	}
	close(release)
	if err := <-poll; err != nil {
		t.Fatal(err)
	}
	published := n.projection.Load().replicas
	persisted := readTickMover(t, n, start.Authority.Entity)
	if persisted.State.Position != start.State.Position || len(published) != 1 ||
		published[0].View.Version != persisted.State.ViewVersion || string(published[0].View.Components["stage"]) != "newer" {
		t.Fatalf("stale event inventory rolled back an acknowledged command: %+v", published)
	}
}
