package meshnode

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestWorkerTickCatchupRequiresAuthorityStoreAtStartup(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 16, Y: 16}}
	for _, mode := range []simulation.Mode{simulation.FixedTick, simulation.Hybrid, simulation.EventDriven} {
		t.Run(string(mode), func(t *testing.T) {
			config := mesh.Config{
				World: "world", Space: "space", Bounds: bounds,
				Assignments: []mesh.Assignment{{Node: "node", Cell: "cell", Bounds: bounds}},
				Secret:      "node-token", ClientToken: "client-token", ChunkSize: 4, IndexSize: 4,
				TickInterval: time.Second, CacheMaxAge: time.Second, EventLimit: 4, HistoryLimit: 4, CacheLimit: 4,
				SimulationMode: mode, WorkerTickCatchup: true,
			}
			if mode == simulation.EventDriven {
				config.ScopedWorkIndex, config.RevisionedWorkIndex = true, true
				config.EventWorkMarkerDelta, config.EventWorkMarkerWatch = true, true
				config.EventTimerWorkCache, config.EventSettledWorkCache, config.EventDeadlineWorkIndex = true, true, true
			}
			if _, err := New(context.Background(), config, "node", "http://localhost", "", nil); !errors.Is(err, ErrPersistentMode) ||
				!strings.Contains(err.Error(), "worker_tick_catchup") {
				t.Fatalf("startup without a Worker authority store: %v", err)
			}
		})
	}
}

func TestFixedTickScheduleBoundsBacklogAndKeepsPhase(t *testing.T) {
	start := time.Unix(0, 0)
	step := 50 * time.Millisecond
	schedule := newFixedTickSchedule(start, step)
	for i, test := range []struct {
		at, want int
		retained bool
		skipped  uint64
	}{
		{at: 49}, {at: 50, want: 50}, {at: 65},
		{at: 320, want: 200, retained: true, skipped: 2},
		{at: 321, want: 250, retained: true},
		{at: 330, want: 300}, {at: 349},
		{at: 350, want: 350},
		{at: 30499, want: 30350, retained: true, skipped: 599},
		{at: 30500, want: 30400, retained: true},
		{at: 30500, want: 30450, retained: true},
		{at: 30500, want: 30500}, {at: 30549}, {at: 30550, want: 30550},
	} {
		due, retained, skipped := schedule.take(start.Add(time.Duration(test.at) * time.Millisecond))
		var want time.Time
		if test.want != 0 {
			want = start.Add(time.Duration(test.want) * time.Millisecond)
		}
		if !due.Equal(want) || retained != test.retained || skipped != test.skipped {
			t.Fatalf("step %d got deadline=%v retained=%t skipped=%d, want %v %t %d",
				i, due, retained, skipped, want, test.retained, test.skipped)
		}
	}
}

func BenchmarkStudioCadenceSampling(b *testing.B) {
	var counters loadCounters
	started := time.Now()
	b.ReportAllocs()
	for range b.N {
		counters.movementTick.lag.Store(int64(time.Millisecond))
		completedAt := time.Now()
		counters.finishCadence(true, false, completedAt.Sub(started), completedAt, nil)
	}
}

type catchupProbe struct {
	seq       int64
	scheduled time.Time
}

type catchupProbeStore struct {
	timerFinalizeBackend
	node         *Node
	reads        atomic.Int64
	started      chan catchupProbe
	releaseFirst chan struct{}
}

func (s *catchupProbeStore) ReadWindows(ctx context.Context, windows [2]authoritykv.ReadWindow, keys []string) (authoritykv.WindowSnapshot, error) {
	seq := s.reads.Add(1)
	lag := time.Duration(s.node.load.movementTick.lag.Load())
	select {
	case s.started <- catchupProbe{seq: seq, scheduled: time.Now().Add(-lag)}:
	case <-ctx.Done():
		return authoritykv.WindowSnapshot{}, ctx.Err()
	}
	switch seq {
	case 1:
		select {
		case <-s.releaseFirst:
			return authoritykv.WindowSnapshot{}, authoritykv.ErrUnavailable
		case <-ctx.Done():
			return authoritykv.WindowSnapshot{}, ctx.Err()
		}
	case 2:
		return s.timerFinalizeBackend.ReadWindows(ctx, windows, keys)
	default:
		<-ctx.Done()
		return authoritykv.WindowSnapshot{}, ctx.Err()
	}
}

func TestV5WorkerTickCatchupRunsRealPasses(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		verifyV5WorkerTickCatchup(t, authoritykv.NewMemory())
	})
	if endpoint := os.Getenv("DWE_TEST_ETCD"); endpoint != "" {
		t.Run("native", func(t *testing.T) {
			backend, err := authoritykv.NewEtcd([]string{endpoint}, nil)
			if err != nil {
				t.Fatal(err)
			}
			verifyV5WorkerTickCatchup(t, backend)
		})
	}
}

func verifyV5WorkerTickCatchup(t *testing.T, backend timerFinalizeBackend) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	kv := &catchupProbeStore{timerFinalizeBackend: backend, started: make(chan catchupProbe), releaseFirst: make(chan struct{})}
	fixture := newControlledHandoffCohortWithDeadline(t, ctx, kv, 1, false, 1, true)
	n := fixture.nodes[0]
	kv.node = n
	const interval = 80 * time.Millisecond
	n.config.SimulationMode = simulation.EventDriven
	n.config.TickInterval = interval
	n.config.WorkerTickCatchup = true
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- n.Run(runCtx) }()
	t.Cleanup(func() {
		stop()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("Worker shutdown: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Error("Worker did not stop")
		}
		if observed := kv.reads.Load(); observed != 3 && !t.Failed() {
			t.Errorf("shutdown started another Tick: %d reads", observed)
		}
	})

	await := func(want int64) catchupProbe {
		t.Helper()
		select {
		case probe := <-kv.started:
			if probe.seq != want {
				t.Fatalf("unexpected read: %+v, want %d", probe, want)
			}
			return probe
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return catchupProbe{}
		}
	}
	await(1)
	// Let several phase deadlines pass under the first deliberately failed
	// storage read. Schedule a timer later than the next retained deadline.
	time.Sleep(6 * interval)
	row := fixture.before[0]
	timer := authority.Timer{ID: "catch-up", At: time.Now(), Command: entity.Command{
		Target: row.Authority.Entity, Kind: entity.SetComponent, Key: "arrived",
		Component: entity.Component{Public: true, Data: []byte("once")},
	}}
	pending, err := n.store.Commit(ctx, n.identity(), row, authority.Update{State: row.State, Timers: []authority.Timer{timer}})
	if err != nil {
		t.Fatal(err)
	}
	close(kv.releaseFirst)
	second := await(2)
	if !second.scheduled.Before(timer.At) {
		t.Fatalf("a subsequent Tick was not dispatched against an older retained deadline: scheduled=%v timer=%v", second.scheduled, timer.At)
	}
	await(3) // Paused before its sparse read. Only the first two passes have finished.
	motion, events, coalesced := n.load.cadenceSnapshot()
	if motion != (cadenceCounts{attempts: 2, failures: 1}) || events != (cadenceCounts{}) || coalesced != 0 ||
		n.load.tickCatchupRetained.Load() < 2 || n.load.tickCatchupSkipped.Load() == 0 ||
		n.load.deadlineIndex.success.Load() != 1 {
		t.Fatalf("attempt and failure counts did not reflect real passes: motion=%+v events=%+v coalesced=%d retained=%d skipped=%d",
			motion, events, coalesced, n.load.tickCatchupRetained.Load(), n.load.tickCatchupSkipped.Load())
	}
	settled, err := n.store.Get(ctx, row.Authority.Entity)
	if err != nil || settled.State.Version != pending.State.Version+1 || len(settled.Timers) != 0 || settled.Authority != row.Authority ||
		settled.Fencing != row.Fencing || string(settled.State.Components["arrived"].Data) != "once" {
		t.Fatalf("retained Tick did not use current time for fenced settlement: %+v err=%v", settled, err)
	}
	key, err := timer.FiringKey()
	if err != nil {
		t.Fatal(err)
	}
	var receipts int
	if _, err := n.store.ReplayJournal(ctx, pending.Revision, func(entry authority.JournalEntry) error {
		if entry.ID != key.ID || entry.Revision != settled.Revision || entry.Outcome != authority.Applied {
			return fmt.Errorf("unexpected catch-up receipt: %+v", entry)
		}
		receipts++
		return nil
	}); err != nil || receipts != 1 {
		t.Fatalf("catch-up did not settle exactly once: receipts=%d err=%v", receipts, err)
	}
}

func TestV5WorkerTickCatchupDoesNotDispatchAfterCancellation(t *testing.T) {
	fixture := newControlledHandoffCohortWithDeadline(t, context.Background(), authoritykv.NewMemory(), 1, false, 1, true)
	n := fixture.nodes[0]
	n.config.SimulationMode = simulation.EventDriven
	n.config.WorkerTickCatchup = true
	n.config.TickInterval = time.Nanosecond
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := n.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled worker: %v", err)
	}
	motion, _, _ := n.load.cadenceSnapshot()
	if motion.attempts != 0 || n.load.tickCatchupRetained.Load() != 0 || n.load.tickCatchupSkipped.Load() != 0 ||
		n.load.deadlineIndex.attempt.Load() != 0 {
		t.Fatalf("a due wake-up won over cancellation: %+v", motion)
	}
}

func TestFixedTickCatchupExecutesFullDurablePassesWithOrderedReceipts(t *testing.T) {
	ctx := context.Background()
	n := newTickFixture(t, authoritykv.NewMemory())
	n.config.SimulationMode, n.config.TickInterval = simulation.Hybrid, 50*time.Millisecond
	n.config.WorkerTickCatchup = true
	before := tickMover(t, n)
	id := before.Authority.Entity
	due := time.Now().Add(-time.Second)
	timers := []authority.Timer{
		{ID: "first", At: due, Command: entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 20}}},
		{ID: "second", At: due.Add(time.Millisecond),
			Command: entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 40}}},
	}
	pending, err := n.store.Commit(ctx, n.identity(), before, authority.Update{State: before.State, Timers: timers})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Unix(0, 0)
	schedule := newFixedTickSchedule(start, n.config.TickInterval)
	now := start.Add(300 * time.Millisecond)
	var realPasses, dropped uint64
	for {
		pulse, _, skipped := schedule.take(now)
		if pulse.IsZero() {
			break
		}
		dropped += skipped
		if err := n.runTick(ctx, tickCombined); err != nil {
			t.Fatal(err)
		}
		realPasses++
	}
	after := readTickMover(t, n, id)
	if realPasses != 3 || dropped != 3 || after.State.Position.X != 6 || after.State.Version != pending.State.Version+5 ||
		len(after.Timers) != 0 || after.Authority != pending.Authority || after.Fencing != pending.Fencing {
		t.Fatalf("unexpected Tick or durable state: real=%d skipped=%d got=%+v", realPasses, dropped, after)
	}
	var effects []float64
	if _, err := n.store.ReplayJournal(ctx, pending.Revision, func(entry authority.JournalEntry) error {
		if entry.Entity == id && entry.Effect != nil && entry.Effect.Kind == entity.SetVelocity {
			effects = append(effects, entry.Effect.Vector.X)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(effects, []float64{20, 40}) {
		t.Fatalf("missed, reordered, or duplicated timer effects: %v", effects)
	}
}

func TestFixedTickCatchupDoesNotDispatchAfterCancellation(t *testing.T) {
	n := newTickFixture(t, authoritykv.NewMemory())
	n.config.WorkerTickCatchup = true
	n.config.TickInterval = time.Nanosecond
	before := tickMover(t, n)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := n.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled worker: %v", err)
	}
	motion, _, _ := n.load.cadenceSnapshot()
	after := readTickMover(t, n, before.Authority.Entity)
	if motion.attempts != 0 || n.load.tickCatchupRetained.Load() != 0 || n.load.tickCatchupSkipped.Load() != 0 ||
		after.Revision != before.Revision {
		t.Fatalf("a due wake-up won over cancellation: motion=%+v, record=%+v", motion, after)
	}
}
