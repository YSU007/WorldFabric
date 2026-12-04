package meshnode

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/balance"
	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

func TestStickyBalanceSplitAndMergeResumeWithoutLoad(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 40, Y: 24}}
	config := mesh.Config{
		Bounds: bounds, Assignments: []mesh.Assignment{{Node: "leader", Cell: "z-retained", Bounds: bounds}},
		DurableStickyOwnership: true, DurableStickyGeometry: true, DurableStickyResize: true, DurableStickyBalance: true,
		Secret: "balance-test-secret", BalanceLeader: "leader", TickInterval: 50 * time.Millisecond,
		BalancePolicy: &balance.Policy{MinSize: 2, MaxCells: 2, High: 10, Low: 1, Weights: balance.Weights{TickMS: 1}},
	}
	store, err := authority.OpenStickyBalanceTopology(ctx, authoritykv.NewMemory(), "meshnode-sticky-balance",
		mesh.Topology{Bounds: bounds, Assignments: config.Assignments}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.EnsureWorkIndex(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AddNode(ctx, mesh.NodeAddRequest{Node: "spare", Cell: "a-child", Zone: "new-zone"}); err != nil {
		t.Fatal(err)
	}

	var blockChildReady atomic.Bool
	leader := stickyBalanceTestWorker(t, ctx, store, config, "leader", "z-retained", nil)
	child := stickyBalanceTestWorker(t, ctx, store, config, "spare", "a-child", &blockChildReady)
	var all []authority.Record
	for i := 0; i <= stickyBalanceItemsPerTick; i++ {
		x := 4.0
		if i == stickyBalanceItemsPerTick {
			x = 32
		}
		record, err := store.Create(ctx, leader.identity(), entity.Spec{
			Kind: "npc", Position: foundation.Vec2{X: x, Y: 10},
		})
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, record)
	}
	moving := all[len(all)-1]
	initial, err := store.TopologyState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	leader.collectCosts(all, initial.Revision)
	leader.load.finishCadence(true, false, 20*time.Millisecond, time.Now(), nil)
	split, err := leader.Rebalance(ctx)
	if err != nil || len(split.Assignments) != 2 || split.Version != initial.Topology.Version+1 {
		t.Fatalf("split publication = %+v, %v", split, err)
	}
	leader.load.entities.Store(nil)
	if _, err := leader.Rebalance(ctx); err != nil {
		t.Fatal(err)
	}
	job, present, err := store.StickyBalance(ctx)
	if err != nil || !present || !job.Split || job.Cursor == 0 {
		t.Fatalf("bounded split progress = %+v, %t, %v", job, present, err)
	}
	blockChildReady.Store(true)
	if _, err := leader.Rebalance(ctx); err != nil {
		t.Fatal(err)
	}
	retry, present, err := store.StickyBalance(ctx)
	if err != nil || !present || retry.Cursor != job.Cursor || retry.Revision <= job.Revision {
		t.Fatalf("aborted split must rotate the attempt revision at the same cursor: %+v, %t, %v", retry, present, err)
	}
	aborted, err := store.Get(ctx, moving.Authority.Entity)
	if err != nil || aborted.Authority != moving.Authority || aborted.Migration == nil || aborted.Migration.Stage != authority.Aborted {
		t.Fatalf("aborted split must preserve the source authority: %+v, %v", aborted, err)
	}
	blockChildReady.Store(false)
	if _, err := leader.Rebalance(ctx); err != nil {
		t.Fatal(err)
	}
	stickyBalanceAssertFinished(t, ctx, store)
	moved, err := store.GetActive(ctx, moving.Authority.Entity)
	if err != nil || moved.Authority.Node != child.member.Node || moved.Authority.Epoch != moving.Authority.Epoch+1 ||
		moved.State.Position != moving.State.Position {
		t.Fatalf("split offload = %+v, %v", moved, err)
	}

	atSplit, err := store.TopologyState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	leader.collectCosts(all[:len(all)-1], atSplit.Revision)
	child.collectCosts([]authority.Record{moved}, atSplit.Revision)
	leader.load.finishCadence(true, false, time.Microsecond, time.Now(), nil)
	child.load.finishCadence(true, false, time.Microsecond, time.Now(), nil)
	merging, err := leader.Rebalance(ctx)
	if err != nil || merging.Version != split.Version {
		t.Fatalf("merge publication before drain = %+v, %v", merging, err)
	}
	job, present, err = store.StickyBalance(ctx)
	if err != nil || !present || job.Split || job.Source.Node != child.member.Node || job.Target.Node != leader.member.Node {
		t.Fatalf("leader-preserving merge = %+v, %t, %v", job, present, err)
	}
	leader.load.entities.Store(nil)
	child.load.entities.Store(nil)
	merged, err := leader.Rebalance(ctx)
	if err != nil || len(merged.Assignments) != 1 || merged.Assignments[0].Node != leader.member.Node ||
		merged.Version != split.Version+1 {
		t.Fatalf("merge after drain = %+v, %v", merged, err)
	}
	stickyBalanceAssertFinished(t, ctx, store)
	returned, err := store.GetActive(ctx, moving.Authority.Entity)
	if err != nil || returned.Authority.Node != leader.member.Node || returned.Authority.Epoch != moved.Authority.Epoch+1 ||
		returned.State.Position != moving.State.Position {
		t.Fatalf("merge offload = %+v, %v", returned, err)
	}
}

func stickyBalanceTestWorker(t *testing.T, ctx context.Context, store *authority.Store, config mesh.Config,
	id foundation.NodeID, cell foundation.CellID, blockedReady *atomic.Bool,
) *Node {
	t.Helper()
	server := httptest.NewUnstartedServer(nil)
	t.Cleanup(server.Close)
	member := mesh.Member{Node: id, Cell: cell, Incarnation: "boot-" + string(id), Endpoint: "http://" + server.Listener.Addr().String()}
	node := &Node{
		store: store, config: config, member: member, http: mesh.NewHTTPClient(),
		known: make(map[foundation.EntityID]knownProjection), cache: meshreplica.NewCache(16, time.Second),
		feed: meshreplica.NewFeed(member.Incarnation, 16),
	}
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	handler := node.Handler()
	server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == mesh.AuthorityOffloadReadyPath && blockedReady != nil && blockedReady.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		handler.ServeHTTP(w, r)
	})
	server.Start()
	return node
}

func stickyBalanceAssertFinished(t *testing.T, ctx context.Context, store *authority.Store) {
	t.Helper()
	if _, present, err := store.StickyBalance(ctx); err != nil || present {
		t.Fatalf("sticky balance is still pending: %t, %v", present, err)
	}
}
