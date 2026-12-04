package meshnode

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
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
	n.EnableLifecycleEvents()
	if !n.EnableMotionLifecycle() {
		t.Fatal("durable timed motion did not enable summaries")
	}
	a := tickMover(t, n)
	b := tickMover(t, n)
	if !n.EnableMotionEntityEvents([]foundation.EntityID{a.Authority.Entity}) {
		t.Fatal("durable motion entity selection failed")
	}
	selectedEvents := func() []runtimeevents.Event {
		return n.lifecycleJournal().Read(runtimeevents.Cursor{}, runtimeevents.MaxPage,
			runtimeevents.Filter{Type: runtimeevents.EntityChanged, Entity: a.Authority.Entity}).Events
	}
	motionEvents := func() []runtimeevents.Event {
		return n.lifecycleJournal().Read(runtimeevents.Cursor{}, runtimeevents.MaxPage,
			runtimeevents.Filter{Type: runtimeevents.TickMotionCommitted}).Events
	}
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
	if events := motionEvents(); len(events) != 0 {
		t.Fatalf("an unknown outcome produced a committed motion summary: %+v", events)
	}
	if events := selectedEvents(); len(events) != 0 {
		t.Fatalf("an unknown outcome produced an exact committed motion event: %+v", events)
	}
	if n.load.motionBatches.rows.Load() != 0 || n.load.motionBatches.unknown.Load() != 1 || n.load.motionBatches.splits.Load() != 0 {
		t.Fatal("the unacknowledged batch must be counted as unknown only")
	}
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if events := motionEvents(); len(events) != 1 || events[0].MotionBatches != 1 || events[0].MotionRows != 2 {
		t.Fatalf("native summary must include only acknowledged batches: %+v", events)
	}
	if events := selectedEvents(); len(events) != 0 {
		t.Fatalf("a backend without revision acknowledgements produced an exact motion event: %+v", events)
	}
	var metrics strings.Builder
	n.load.motionBatches.writeMetrics(&metrics)
	for _, series := range []string{
		"dwe_world_motion_batch_acknowledged_total 1",
		"dwe_world_motion_batch_rows_acknowledged_total 2",
		"dwe_world_motion_batch_splits_total 0",
		"dwe_world_motion_batch_unknown_total 1",
	} {
		if !strings.Contains(metrics.String(), "\n"+series+"\n") {
			t.Fatalf("missing series %q", series)
		}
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
	if n.load.motionBatches.rows.Load() != 1 || n.load.motionBatches.acknowledged.Load() != 1 ||
		n.load.motionBatches.unknown.Load() != 0 || n.load.motionBatches.splits.Load() != 1 {
		t.Fatal("splitting a conflict must only acknowledge the successful singleton")
	}
}

func TestDurableTickFillsCompactMotionRemainder(t *testing.T) {
	ctx := context.Background()
	node := newTickFixtureWithStorage(t, authoritykv.NewMemory(), true, true)
	node.config.DurableMotionBatchSize = authority.MaxMotionBatch

	const count = authority.MaxMotionBatch + 8
	ids := make([]foundation.EntityID, count)
	for i := range ids {
		ids[i] = tickMover(t, node).Authority.Entity
	}
	if err := node.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if node.load.motionBatches.acknowledged.Load() != 2 || node.load.motionBatches.rows.Load() != count {
		t.Fatalf("compact motion filled %d writes for %d rows", node.load.motionBatches.acknowledged.Load(), node.load.motionBatches.rows.Load())
	}
	for _, id := range ids {
		row := readTickMover(t, node, id)
		if row.State.Position.X != .001 || row.State.Version != 2 || row.State.ViewVersion != 2 {
			t.Fatalf("entity %d did not move exactly once: %+v", id, row)
		}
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

type revisionedTickBackend interface {
	authoritykv.RevisionStore
	authoritykv.ScopedStore
}

type tickTransactionCounter struct {
	revisionedTickBackend
	checks      []int
	writes      []int
	results     []error
	rejectWrite func(int) error
}

func (kv *tickTransactionCounter) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	kv.checks = append(kv.checks, len(checks))
	kv.writes = append(kv.writes, len(writes))
	if kv.rejectWrite != nil {
		if err := kv.rejectWrite(len(writes)); err != nil {
			kv.results = append(kv.results, err)
			return false, 0, err
		}
	}
	ok, revision, err := kv.revisionedTickBackend.TransactRevision(ctx, checks, writes)
	kv.results = append(kv.results, err)
	return ok, revision, err
}

func TestDurableTickSubmitsOnlyBoundedTransactions(t *testing.T) {
	ctx := context.Background()
	kv := &tickTransactionCounter{revisionedTickBackend: authoritykv.NewMemory()}
	n := newTickFixtureWithWorkIndex(t, kv, true)
	const movers = 128
	for range movers {
		tickMover(t, n)
	}
	kv.checks, kv.writes = nil, nil
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(kv.writes, []int{64, 64}) || !slices.Equal(kv.checks, []int{67, 67}) {
		t.Fatalf("batch comparisons %v, writes %v", kv.checks, kv.writes)
	}
	for id := foundation.EntityID(1); id <= movers; id++ {
		committed := readTickMover(t, n, id)
		if committed.State.Position.X != .001 || committed.State.Version != 2 || n.known[id].revision != committed.Revision {
			t.Fatalf("invalid committed or projected row %d: %+v", id, committed)
		}
	}
}

func TestDurableTickConfiguredMotionBatchSize(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name           string
		size, movers   int
		writes, checks []int
	}{
		{"hot-cell", 80, 80, []int{80}, []int{83}},
		{"absolute-bound", mesh.MaxDurableMotionBatchSize, mesh.MaxDurableMotionBatchSize + 1, []int{94, 1}, []int{97, 4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kv := &tickTransactionCounter{revisionedTickBackend: authoritykv.NewMemory()}
			node := newTickFixtureWithWorkIndex(t, kv, true)
			node.config.DurableMotionBatchSize = tc.size
			initial := make([]authority.Record, tc.movers)
			for i := range initial {
				initial[i] = tickMover(t, node)
			}
			kv.checks, kv.writes = nil, nil
			if err := node.tick(ctx); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(kv.writes, tc.writes) || !slices.Equal(kv.checks, tc.checks) {
				t.Fatalf("batch checks %v and writes %v, want checks %v and writes %v", kv.checks, kv.writes, tc.checks, tc.writes)
			}
			for _, before := range initial {
				id := before.Authority.Entity
				committed := readTickMover(t, node, id)
				if committed.Authority != before.Authority || committed.Fencing != before.Fencing ||
					committed.State.Position.X != .001 || committed.State.Version != before.State.Version+1 ||
					committed.State.ViewVersion != before.State.ViewVersion+1 || node.known[id].revision != committed.Revision {
					t.Fatalf("expected one fenced motion step for entity %d: %+v", id, committed)
				}
			}
			counts := &node.load.motionBatches
			if counts.rows.Load() != uint64(tc.movers) || counts.acknowledged.Load() != uint64(len(tc.writes)) ||
				counts.splits.Load() != 0 || counts.unknown.Load() != 0 {
				t.Fatal("configured batch counters did not match canonical results")
			}
		})
	}
}

func TestDurableTickSplitsBatchesWithWorkIndexWrites(t *testing.T) {
	ctx := context.Background()
	kv := &tickTransactionCounter{revisionedTickBackend: authoritykv.NewMemory()}
	n := newTickFixtureWithWorkIndex(t, kv, true)
	start := foundation.Vec2{X: n.config.Bounds.Max.X - .0005}
	for range mesh.DefaultDurableMotionBatchSize {
		if _, err := n.store.Create(ctx, n.identity(), entity.Spec{
			Kind: "stop-at-edge", Position: start, Velocity: foundation.Vec2{X: 1},
		}); err != nil {
			t.Fatal(err)
		}
	}
	kv.checks, kv.writes = nil, nil
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	// Each successful write set includes one record and one work-index key
	// per entity. The write list for the full cohort exceeds its own budget.
	if !slices.Equal(kv.writes, []int{64, 64}) || !slices.Equal(kv.checks, []int{35, 35}) {
		t.Fatalf("batch comparisons %v, writes %v", kv.checks, kv.writes)
	}
	for id := foundation.EntityID(1); id <= mesh.DefaultDurableMotionBatchSize; id++ {
		committed := readTickMover(t, n, id)
		if committed.State.Position != start || committed.State.Velocity != (foundation.Vec2{}) ||
			committed.State.Version != 2 || committed.State.ViewVersion != 1 || n.known[id].revision != committed.Revision {
			t.Fatalf("invalid stopped row %d: %+v", id, committed)
		}
	}
}

func TestDurableTickKeepsUnsplitRejections(t *testing.T) {
	for _, tc := range []struct {
		name string
		rows int
		err  error
	}{
		{"generic", mesh.DefaultDurableMotionBatchSize, authoritykv.ErrRejected},
		{"unknown", 80, errors.Join(authoritykv.ErrTransactionLimit, authoritykv.ErrResultUnknown)},
		{"one_row", 1, authoritykv.ErrTransactionLimit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			kv := &tickTransactionCounter{revisionedTickBackend: authoritykv.NewMemory()}
			n := newTickFixtureWithWorkIndex(t, kv, true)
			n.config.DurableMotionBatchSize = max(mesh.DefaultDurableMotionBatchSize, tc.rows)
			for range tc.rows {
				tickMover(t, n)
			}
			kv.writes = nil
			kv.rejectWrite = func(int) error { return tc.err }
			if err := n.tick(ctx); !errors.Is(err, tc.err) || errors.Is(err, authority.ErrMotionLimit) {
				t.Fatalf("expected original write rejection %v, got %v", tc.err, err)
			}
			if !slices.Equal(kv.writes, []int{tc.rows}) {
				t.Fatalf("rejection triggered extra writes: %v", kv.writes)
			}
			if current := readTickMover(t, n, 1); current.State.Version != 1 {
				t.Fatalf("unexpected fallback motion: %+v", current)
			}
		})
	}
}

func TestDurableTickSplitsNativeMotionTransactionLimit(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_MOTION_LIMIT_ETCD")
	if endpoint == "" {
		t.Skip("set DWE_TEST_MOTION_LIMIT_ETCD to an isolated etcd started with --max-txn-ops=40")
	}
	client, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name           string
		size, rows     int
		writes, checks []int
		rejections     []int
	}{
		{"default", 0, mesh.DefaultDurableMotionBatchSize, []int{64, 32, 32}, []int{66, 34, 34}, []int{0}},
		{"larger", 80, 80, []int{80, 40, 20, 20, 40, 20, 20}, []int{82, 42, 22, 22, 42, 22, 22}, []int{0, 1, 4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			kv := &tickTransactionCounter{revisionedTickBackend: client}
			// The deliberately lower backend limit also affects scoped index
			// multi-key reads. Use the full scan to isolate motion writes.
			n := newTickFixture(t, kv)
			n.config.DurableMotionBatchSize = tc.size
			for range tc.rows {
				tickMover(t, n)
			}
			kv.checks, kv.writes, kv.results = nil, nil, nil
			if err := n.tick(ctx); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(kv.writes, tc.writes) || !slices.Equal(kv.checks, tc.checks) {
				t.Fatalf("batch comparisons %v, writes %v, results %v", kv.checks, kv.writes, kv.results)
			}
			for i, err := range kv.results {
				if slices.Contains(tc.rejections, i) {
					if !errors.Is(err, authoritykv.ErrTransactionLimit) {
						t.Fatalf("write attempt %d must return an explicit transaction limit: %v", i, err)
					}
				} else if err != nil {
					t.Fatalf("write attempt %d must succeed: %v", i, err)
				}
			}
			for id := foundation.EntityID(1); id <= foundation.EntityID(tc.rows); id++ {
				current := readTickMover(t, n, id)
				if current.State.Position.X != .001 || current.State.Version != 2 || n.known[id].revision != current.Revision {
					t.Fatalf("expected one motion per entity after split, got %+v", current)
				}
			}
			counts := &n.load.motionBatches
			if counts.rows.Load() != uint64(tc.rows) || counts.acknowledged.Load() != uint64(len(tc.writes)-len(tc.rejections)) ||
				counts.unknown.Load() != 0 || counts.splits.Load() != uint64(len(tc.rejections)) {
				t.Fatal("native split counters do not match verified committed rows")
			}
			t.Logf("native etcd comparison and write lists %v and %v, explicit rejections %v", kv.checks, kv.writes, tc.rejections)
		})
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
