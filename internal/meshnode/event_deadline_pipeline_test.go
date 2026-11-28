package meshnode

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
)

type pipelineRecordGate struct {
	once    sync.Once
	started chan struct{}
	release chan struct{}
}

type pipelineKV struct {
	*authoritykv.Memory
	gates              sync.Map // record key suffix to *pipelineRecordGate
	canonicalExactKeys atomic.Uint64
}

// The sparse reader uses exact batch reads. The gate independently waits on
// the entity job's mandatory reread under the authority stripe.
func (kv *pipelineKV) Get(ctx context.Context, key string) (authoritykv.Value, bool, error) {
	if _, suffix, ok := strings.Cut(key, "/records/"); ok {
		if value, found := kv.gates.Load(suffix); found {
			gate := value.(*pipelineRecordGate)
			gate.once.Do(func() { close(gate.started) })
			select {
			case <-ctx.Done():
				return authoritykv.Value{}, false, ctx.Err()
			case <-gate.release:
			}
		}
	}
	return kv.Memory.Get(ctx, key)
}

func (kv *pipelineKV) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	for _, key := range keys {
		if strings.Contains(key, "/records/") {
			kv.canonicalExactKeys.Add(1)
		}
	}
	return kv.Memory.GetMany(ctx, keys)
}

func (kv *pipelineKV) gate(id foundation.EntityID) *pipelineRecordGate {
	gate := &pipelineRecordGate{started: make(chan struct{}), release: make(chan struct{})}
	kv.gates.Store(fmt.Sprintf("%x", id), gate)
	return gate
}

func newDeadlinePipelineFixture(t *testing.T, ctx context.Context, kv *pipelineKV) *Node {
	t.Helper()
	n := newTickFixture(t, kv)
	if err := n.store.Detach(ctx, n.identity()); err != nil {
		t.Fatal(err)
	}
	n.config.SimulationMode = simulation.EventDriven
	n.config.EventDeadlineWorkIndex = true
	n.config.EventDeadlinePipelineWindows = 2
	n.config.DurableTickParallelism = 1
	n.deadlinePipeline = newEventDeadlinePipeline(n.config.EventDeadlinePipelineWindows, n.durableTickParallelism())
	var err error
	n.workIndex, err = n.store.EnsureEventDeadlineWorkIndex(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	n.member.Incarnation = "pipelined-owner"
	if err := n.store.AttachWithEventDeadlineWorkIndex(ctx, n.member, 0); err != nil {
		t.Fatal(err)
	}
	return n
}

func pipelineDueRecord(t *testing.T, ctx context.Context, n *Node) (authority.Record, authority.CommandKey) {
	t.Helper()
	row, err := n.store.Create(ctx, n.identity(), entity.Spec{Kind: "troop"})
	if err != nil {
		t.Fatal(err)
	}
	timer := authority.Timer{
		Group: "march", ID: "arrival", At: time.Unix(500, 0),
		Command: entity.Command{
			Target: row.Authority.Entity, Kind: entity.SetComponent, Key: "march",
			Component: entity.Component{Public: true, Data: []byte("arrived")},
		},
	}
	row, err = n.store.Commit(ctx, n.identity(), row, authority.Update{State: row.State, Timers: []authority.Timer{timer}})
	if err != nil {
		t.Fatal(err)
	}
	key, err := timer.FiringKey()
	if err != nil {
		t.Fatal(err)
	}
	return row, key
}

func expectPipelineSignal(t *testing.T, ctx context.Context, condition func() bool, what string) {
	t.Helper()
	probe := time.NewTicker(time.Millisecond)
	defer probe.Stop()
	for !condition() {
		select {
		case <-ctx.Done():
			t.Fatalf("%s: %v", what, ctx.Err())
		case <-probe.C:
		}
	}
}

func TestEventDeadlinePipelineJoinsWorkAndPublicationBeforeCompletion(t *testing.T) {
	t.Run("ordinary", func(t *testing.T) { testDeadlinePipelineCompletions(t, false) })
	t.Run("selective", func(t *testing.T) { testDeadlinePipelineCompletions(t, true) })
}

func testDeadlinePipelineCompletions(t *testing.T, selective bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	kv := &pipelineKV{Memory: authoritykv.NewMemory()}
	n := newDeadlinePipelineFixture(t, ctx, kv)
	n.config.EventDeadlinePipelineSelective = selective
	p := n.deadlinePipeline
	first, firstKey := pipelineDueRecord(t, ctx, n)
	firstGate := kv.gate(first.Authority.Entity)
	n.projectionMu.Lock()
	locked := true
	defer func() {
		if locked {
			n.projectionMu.Unlock()
		}
	}()
	pulses := make(chan time.Time)
	stopped := make(chan error, 1)
	go func() { stopped <- n.runEventDeadlinePulses(ctx, pulses) }()
	pulse := func() {
		t.Helper()
		select {
		case pulses <- time.Now():
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	assertNoCompletion := func() {
		t.Helper()
		motion, _, _ := n.load.cadenceSnapshot()
		if motion.attempts != 0 || p.completed.Load() != 0 {
			t.Fatalf("an unfinished window counted as a Tick: %+v", motion)
		}
	}

	pulse()
	select {
	case <-firstGate.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	assertNoCompletion()
	readsBefore := kv.canonicalExactKeys.Load()
	pulse()
	expectPipelineSignal(t, ctx, func() bool { return p.coalesced.Load() == 1 && p.activeWindows.Load() == 1 }, "duplicate-only window did not coalesce")
	var expectedDuplicateReads uint64 = 1
	if selective {
		expectedDuplicateReads = 0
	}
	if p.acceptedJobs.Load() != 1 || p.duplicateRows.Load() != 1 ||
		kv.canonicalExactKeys.Load()-readsBefore != expectedDuplicateReads ||
		p.suppressedBeforeRead.Load() != 1-expectedDuplicateReads {
		t.Fatal("duplicate-only window miscounted work or performed the wrong canonical read")
	}
	assertNoCompletion()

	second, secondKey := pipelineDueRecord(t, ctx, n)
	secondGate := kv.gate(second.Authority.Entity)
	readsBefore = kv.canonicalExactKeys.Load()
	pulse()
	expectPipelineSignal(t, ctx, func() bool { return p.acceptedJobs.Load() == 2 && p.activeWindows.Load() == 2 }, "mixed window did not reserve only its new job")
	if kv.canonicalExactKeys.Load()-readsBefore != 1+expectedDuplicateReads {
		t.Fatal("mixed window dropped its new read or reread its reserved entity")
	}
	select {
	case <-secondGate.started:
		t.Fatal("entity work exceeded the common one-job limit")
	default:
	}
	pulse()
	expectPipelineSignal(t, ctx, func() bool { return p.windowBackpressure.Load() == 1 }, "admission exceeded the window limit")
	assertNoCompletion()

	close(firstGate.release)
	select {
	case <-secondGate.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if p.finishedJobs.Load() != 1 || p.activeJobs.Load() != 1 {
		t.Fatal("second entity did not acquire exactly the released work slot")
	}
	close(secondGate.release)
	expectPipelineSignal(t, ctx, func() bool { return p.finishedJobs.Load() == 2 }, "both durable jobs did not finish")
	assertNoCompletion()

	n.projectionMu.Unlock()
	locked = false
	expectPipelineSignal(t, ctx, func() bool { return p.completed.Load() == 2 && p.activeWindows.Load() == 0 }, "publication did not unblock both logical ticks")
	motion, _, _ := n.load.cadenceSnapshot()
	if motion.attempts != 2 || motion.failures != 0 || p.duplicateRows.Load() != 2 || n.scopeRevision != 0 || n.projectedTopology.Load() != 0 {
		t.Fatalf("pipeline completions changed the full inventory or miscounted work: %+v", motion)
	}
	for _, result := range []struct {
		row authority.Record
		key authority.CommandKey
	}{{first, firstKey}, {second, secondKey}} {
		id := result.row.Authority.Entity
		ok, err := n.store.LookupReceipt(ctx, id, result.key)
		if err != nil || !ok || !n.hasLocalReplica(id) {
			t.Fatalf("entity %d lacks its settled receipt or publication: %t %v", id, ok, err)
		}
	}
	// Arm a second due timer on the previously reserved entity. Once the
	// old window publishes and releases the slot it is eligible again.
	original, err := n.store.GetActive(ctx, first.Authority.Entity)
	if err != nil {
		t.Fatal(err)
	}
	timer := first.Timers[0]
	timer.ID = "follow-up"
	timer.Command.Component.Data = []byte("settled again")
	if _, err := n.store.Commit(ctx, n.identity(), original, authority.Update{State: original.State, Timers: []authority.Timer{timer}}); err != nil {
		t.Fatal(err)
	}
	pulse()
	expectPipelineSignal(t, ctx, func() bool { return p.completed.Load() == 3 && p.activeWindows.Load() == 0 }, "next due timer did not regain its released reservation")
	key, err := timer.FiringKey()
	if err != nil {
		t.Fatal(err)
	}
	ok, err := n.store.LookupReceipt(ctx, original.Authority.Entity, key)
	if err != nil || !ok || p.acceptedJobs.Load() != 3 || p.duplicateRows.Load() != 2 ||
		p.suppressedBeforeRead.Load() != 2*(1-expectedDuplicateReads) {
		t.Fatalf("another deadline on the previously reserved entity did not settle: %t %v", ok, err)
	}
	pulse()
	expectPipelineSignal(t, ctx, func() bool { return p.completed.Load() == 4 && p.activeWindows.Load() == 0 }, "a genuinely empty page did not complete its logical Tick")
	if p.coalesced.Load() != 1 {
		t.Fatal("a genuinely empty page was mistaken for suppressed in-flight work")
	}

	cancel()
	if err := <-stopped; !errors.Is(err, context.Canceled) {
		t.Fatalf("pipeline did not exit after cancellation: %v", err)
	}
}

func TestEventDeadlinePipelineShutdownJoinsInFlightWork(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	kv := &pipelineKV{Memory: authoritykv.NewMemory()}
	n := newDeadlinePipelineFixture(t, ctx, kv)
	row, key := pipelineDueRecord(t, ctx, n)
	gate := kv.gate(row.Authority.Entity)
	pulses := make(chan time.Time, 1)
	pulses <- time.Now()
	stopped := make(chan error, 1)
	go func() { stopped <- n.runEventDeadlinePulses(ctx, pulses) }()
	select {
	case <-gate.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
	select {
	case err := <-stopped:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown failed to join a window stopped in a backend call")
	}
	p := n.deadlinePipeline
	if p.activeWindows.Load() != 0 || p.activeJobs.Load() != 0 || len(p.inflight) != 0 ||
		p.startedJobs.Load() != 1 || p.finishedJobs.Load() != 1 {
		t.Fatalf("shutdown left a reservation or work permit open: %+v", p)
	}
	ok, err := n.store.LookupReceipt(context.Background(), row.Authority.Entity, key)
	if err != nil || ok || n.hasLocalReplica(row.Authority.Entity) {
		t.Fatalf("canceled job published or committed an outcome: %t %v", ok, err)
	}
}

func TestEventDeadlinePipelineAdmitsLaterPageWhileEarlierPageHasAnOutstandingJob(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	kv := &pipelineKV{Memory: authoritykv.NewMemory()}
	n := newDeadlinePipelineFixture(t, ctx, kv)
	first, _ := pipelineDueRecord(t, ctx, n)
	gate := kv.gate(first.Authority.Entity)
	const size = 513
	for range size - 1 {
		pipelineDueRecord(t, ctx, n)
	}
	pulses := make(chan time.Time, 2)
	stopped := make(chan error, 1)
	go func() { stopped <- n.runEventDeadlinePulses(ctx, pulses) }()
	pulses <- time.Now()
	select {
	case <-gate.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	p := n.deadlinePipeline
	if count := p.acceptedJobs.Load(); count == 0 || count >= size {
		t.Fatalf("the test did not stop after the first bounded page: %d", count)
	}
	pulses <- time.Now()
	expectPipelineSignal(t, ctx, func() bool { return p.acceptedJobs.Load() == size }, "outstanding first page prevented later candidate admission")
	if p.completed.Load() != 0 || p.activeJobs.Load() != 1 || p.activeWindows.Load() != 2 || p.duplicateRows.Load() != 0 {
		t.Fatal("later page admission under backlog ran or acknowledged jobs before a shared work slot was free")
	}
	cancel()
	select {
	case err := <-stopped:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("pipelines did not withdraw a full canceled backlog")
	}
}
