package meshnode

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
)

func TestEventDeadlineTickPublishesSparseUpdatesWithoutAdvancingInventory(t *testing.T) {
	ctx := context.Background()
	n := newTickFixture(t, authoritykv.NewMemory())
	old := n.identity()
	if err := n.store.Detach(ctx, old); err != nil {
		t.Fatal(err)
	}
	n.config.SimulationMode = simulation.EventDriven
	n.config.EventDeadlineWorkIndex = true
	index, err := n.store.EnsureEventDeadlineWorkIndex(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	n.workIndex = index
	n.member.Incarnation = "event-owner"
	if err := n.store.AttachWithEventDeadlineWorkIndex(ctx, n.member, 0); err != nil {
		t.Fatal(err)
	}
	static, err := n.store.Create(ctx, n.identity(), entity.Spec{Kind: "city"})
	if err != nil {
		t.Fatal(err)
	}
	troop, err := n.store.Create(ctx, n.identity(), entity.Spec{Kind: "troop"})
	if err != nil {
		t.Fatal(err)
	}
	timer := authority.Timer{
		Group: "march", ID: "arrival", At: time.Unix(500, 0),
		Command: entity.Command{
			Target: troop.Authority.Entity, Kind: entity.SetComponent, Key: "march",
			Component: entity.Component{Public: true, Data: []byte("arrived")},
		},
	}
	if troop, err = n.store.Commit(ctx, n.identity(), troop, authority.Update{State: troop.State, Timers: []authority.Timer{timer}}); err != nil {
		t.Fatal(err)
	}
	if err := n.refreshEventInventory(ctx); err != nil {
		t.Fatal(err)
	}
	if !n.loaded.Load() || !n.hasLocalReplica(static.Authority.Entity) || !n.hasLocalReplica(troop.Authority.Entity) {
		t.Fatal("the first full refresh did not load both entities")
	}
	beforeHorizon := n.scopeRevision
	beforeTopology := n.projectedTopology.Load()
	beforeCosts := n.load.entities.Load()
	if beforeCosts.Real != 2 || beforeCosts.Pending != 1 || beforeHorizon == 0 || beforeTopology == 0 || n.load.deadlineIndex.success.Load() != 0 {
		t.Fatalf("unexpected inventory costs, horizon or topology: %+v %d %d", beforeCosts, beforeHorizon, beforeTopology)
	}
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	key, err := timer.FiringKey()
	if err != nil {
		t.Fatal(err)
	}
	settled, err := n.store.LookupReceipt(ctx, troop.Authority.Entity, key)
	if err != nil || !settled {
		t.Fatalf("due tick did not settle: %t %v", settled, err)
	}
	received, err := n.store.GetActive(ctx, troop.Authority.Entity)
	if err != nil || len(received.Timers) != 0 || received.State.ViewVersion <= troop.State.ViewVersion {
		t.Fatalf("due record was not advanced: %+v %v", received, err)
	}
	if !n.hasLocalReplica(static.Authority.Entity) || n.known[troop.Authority.Entity].revision != received.Revision ||
		n.scopeRevision != beforeHorizon || n.projectedTopology.Load() != beforeTopology || n.load.entities.Load() != beforeCosts {
		t.Fatal("sparse publication replaced complete inventory evidence")
	}

	if _, err := n.store.Commit(ctx, n.identity(), static, authority.Update{State: static.State, Deleted: true}); err != nil {
		t.Fatal(err)
	}
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if !n.hasLocalReplica(static.Authority.Entity) || n.load.deadlineIndex.deadlineRows.Load() != 1 ||
		n.load.deadlineIndex.canonicalRows.Load() != 1 || n.load.deadlineIndex.oldestDue.Load() != 0 {
		t.Fatal("empty sparse tick changed projection or reported new candidates")
	}
	if err := n.refreshEventInventory(ctx); err != nil {
		t.Fatal(err)
	}
	if n.hasLocalReplica(static.Authority.Entity) || n.load.entities.Load().Real != 1 || n.scopeRevision <= beforeHorizon {
		t.Fatal("complete refresh failed to remove the entity and refresh load evidence")
	}
	var report strings.Builder
	n.load.deadlineIndex.writeMetrics(&report)
	for _, line := range []string{
		`dwe_world_work_tick_deadline_index_total{kind="attempt"} 2`,
		`dwe_world_work_tick_deadline_index_total{kind="success"} 2`,
		`dwe_world_work_tick_deadline_index_total{kind="projection_success"} 2`,
		`dwe_world_event_timer_settlement_delay_seconds_bucket{le="+Inf"} 1`,
		`dwe_world_event_timer_settlement_delay_seconds_count 1`,
	} {
		if !strings.Contains(report.String(), "\n"+line+"\n") {
			t.Fatalf("missing metric %q", line)
		}
	}
}

func TestEventDeadlineInventoryRecoversTimerlessOldIncarnation(t *testing.T) {
	ctx := context.Background()
	n := newTickFixture(t, authoritykv.NewMemory())
	city, err := n.store.Create(ctx, n.identity(), entity.Spec{Kind: "city"})
	if err != nil {
		t.Fatal(err)
	}
	old := n.identity()
	if err := n.store.Detach(ctx, old); err != nil {
		t.Fatal(err)
	}
	n.config.SimulationMode = simulation.EventDriven
	n.config.EventDeadlineWorkIndex = true
	index, err := n.store.EnsureEventDeadlineWorkIndex(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	n.workIndex = index
	n.member.Incarnation = "city-replacement"
	if err := n.store.AttachWithEventDeadlineWorkIndex(ctx, n.member, 0); err != nil {
		t.Fatal(err)
	}
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	row, err := n.store.Get(ctx, city.Authority.Entity)
	if err != nil || row.Authority != city.Authority || n.loaded.Load() || n.hasLocalReplica(city.Authority.Entity) {
		t.Fatalf("an empty sparse pass recovered or published a timerless row: %+v %v", row, err)
	}
	if err := n.refreshEventInventory(ctx); err != nil {
		t.Fatal(err)
	}
	after, err := n.store.GetActive(ctx, city.Authority.Entity)
	if err != nil || after.Authority.Incarnation != n.member.Incarnation || after.Authority.Epoch != city.Authority.Epoch+1 ||
		after.Fencing == city.Fencing || !n.loaded.Load() || !n.hasLocalReplica(city.Authority.Entity) {
		t.Fatalf("full refresh did not recover the row and publish readiness: %+v %v", after, err)
	}
	_, err = n.store.Commit(ctx, old, city, authority.Update{State: city.State})
	if !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("the replaced incarnation was able to write: %v", err)
	}
}

// A blocked owner scan may delay readiness but cannot hold up the separate
// deadline lane. Embed the other native Memory interfaces unchanged.
type deadlineInventoryGate struct {
	*authoritykv.Memory
	once             sync.Once
	started, unblock chan struct{}
}

func (kv *deadlineInventoryGate) ListRevision(ctx context.Context, prefix string) ([]authoritykv.Value, int64, error) {
	if strings.Contains(prefix, "/work/v1/") {
		kv.once.Do(func() { close(kv.started) })
		select {
		case <-kv.unblock:
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		}
	}
	return kv.Memory.ListRevision(ctx, prefix)
}

func TestEventDeadlinePollProgressesWhileFullInventoryWaits(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	kv := &deadlineInventoryGate{
		Memory: authoritykv.NewMemory(), started: make(chan struct{}), unblock: make(chan struct{}),
	}
	n := newTickFixture(t, kv)
	if err := n.store.Detach(ctx, n.identity()); err != nil {
		t.Fatal(err)
	}
	n.config.SimulationMode, n.config.EventDeadlineWorkIndex = simulation.EventDriven, true
	var err error
	n.workIndex, err = n.store.EnsureEventDeadlineWorkIndex(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	n.member.Incarnation = "independent-inventory"
	if err := n.store.AttachWithEventDeadlineWorkIndex(ctx, n.member, 0); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { result <- n.refreshEventInventory(ctx) }()
	select {
	case <-kv.started:
	case err := <-result:
		t.Fatalf("refresh returned before the backend gate: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	poll := make(chan error, 1)
	go func() { poll <- n.tick(ctx) }()
	select {
	case err := <-poll:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("sparse deadline poll blocked on the projection lane")
	}
	if n.loaded.Load() || n.load.deadlineIndex.success.Load() != 1 || n.load.deadlineIndex.projectionSuccess.Load() != 0 {
		t.Fatal("a successful sparse poll altered startup or projection readiness")
	}
	close(kv.unblock)
	select {
	case err := <-result:
		if err != nil || !n.loaded.Load() || n.load.deadlineIndex.projectionSuccess.Load() != 1 {
			t.Fatalf("the released refresh did not publish readiness: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
