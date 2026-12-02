package profilemesh

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

func TestSupplierDeltaPublishesOnlyAfterWholeManifestVerification(t *testing.T) {
	for _, tc := range []struct {
		name    string
		indexed bool
	}{{"detached", false}, {"indexed", true}} {
		t.Run(tc.name, func(t *testing.T) { testSupplierGeneration(t, tc.indexed) })
	}
}

func testSupplierGeneration(t *testing.T, indexed bool) {
	ctx := context.Background()
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 10, Y: 10}}
	config := mesh.Config{World: "world", Space: "space", Bounds: bounds, Secret: "peer", ClientToken: "client",
		DurableStickyOwnership: true, ReplicaSupplierSnapshot: true, ReplicaSupplierSnapshotDelta: true}
	type source struct {
		feed        *meshreplica.Feed
		replacement *meshreplica.Feed
		mux         *http.ServeMux
		member      mesh.SnapshotSupplier
	}
	var suppliers [2]source
	var reads, turnoverOn, newCursorCalls atomic.Int32
	var revision atomic.Int64
	var block atomic.Bool
	entered, release := make(chan struct{}), make(chan struct{})
	var notify sync.Once
	revision.Store(20)
	replica := func(owner foundation.CellID, id foundation.EntityID, epoch foundation.Epoch, version foundation.Version) ghost.Replica {
		return ghost.Replica{Owner: owner, Epoch: epoch, View: entity.View{ID: id, Version: version,
			Kind: string(owner), Position: foundation.Vec2{X: float64(epoch)}, Components: map[string][]byte{"public": []byte("owned")}}}
	}
	var endpoints []string
	for i := range suppliers {
		mux := http.NewServeMux()
		server := httptest.NewServer(mux)
		defer server.Close()
		incarnation := fmt.Sprintf("incarnation-%d", i)
		id := fmt.Sprintf("cell-%d", i)
		member := mesh.Member{Cell: foundation.CellID(id), Node: foundation.NodeID(id), Incarnation: incarnation, Endpoint: server.URL}
		p := &suppliers[i]
		*p = source{feed: meshreplica.NewFeed(incarnation, 2), mux: mux, member: mesh.SnapshotSupplier{Member: member, Revision: 20}}
		endpoints = append(endpoints, server.URL)
		first := foundation.EntityID(i + 1)
		// ID 3 wins on supplier 0 until its tombstone, at which point
		// the lower-Epoch row on the other supplier must still exist.
		if err := p.feed.Publish([]ghost.Replica{replica(member.Cell, first, 1, 1), replica(member.Cell, 3, foundation.Epoch(2-i), 1)}); err != nil {
			t.Fatal(err)
		}
		if i == 1 {
			p.replacement = meshreplica.NewFeed("replacement", 2)
			if err := p.replacement.Publish([]ghost.Replica{replica(member.Cell, first, 2, 12), replica(member.Cell, 3, 1, 1)}); err != nil {
				t.Fatal(err)
			}
		}
		mux.HandleFunc("POST "+mesh.ReplicaPagePath, func(w http.ResponseWriter, r *http.Request) {
			feed, memberRevision := p.feed, int64(20)
			if i == 1 && revision.Load() == 21 {
				feed, memberRevision = p.replacement, 21
			}
			var req mesh.ReplicaPageRequest
			if !mesh.Authorized(r, config.Secret) || mesh.Decode(w, r, &req) != nil || req.SupplierFence == nil ||
				req.SupplierFence.ClusterID != 11 || req.SupplierFence.TopologyRevision != 5 || req.SupplierFence.MemberRevision != memberRevision ||
				req.SupplierFence.World != config.World || req.SupplierFence.Space != config.Space || req.Bounds != bounds {
				t.Error("supplier capture lost its exact direct fence")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if revision.Load() == 21 && req.Generation == "" {
				newCursorCalls.Add(1)
			}
			if i == 0 && block.Load() {
				notify.Do(func() { close(entered) })
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
			}
			frame, err := feed.Frame(req.ReplicaRequest)
			if err != nil {
				t.Error(err)
				return
			}
			mesh.WriteJSON(w, http.StatusOK, mesh.ObservationPage[mesh.ReplicaChange]{Pages: 1, TopologyVersion: 4,
				Replica: &mesh.ReplicaPageVersion{Generation: frame.Generation, Base: frame.Base, Sequence: frame.Sequence, Reset: frame.Reset},
				Items:   frame.Changes})
		})
	}
	suppliers[0].mux.HandleFunc("POST "+mesh.SupplierSnapshotPath, func(w http.ResponseWriter, r *http.Request) {
		if reads.Add(1) == turnoverOn.Load() {
			revision.Store(21)
		}
		first, second := suppliers[0].member, suppliers[1].member
		if revision.Load() == 21 {
			second.Revision, second.Incarnation = 21, "replacement"
		}
		mesh.WriteJSON(w, http.StatusOK, mesh.SupplierSnapshot{ClusterID: 11, TopologyVersion: 4, TopologyRevision: 5,
			Suppliers: []mesh.SnapshotSupplier{first, second}})
	})
	rt, err := New(config, endpoints, nil)
	if err != nil {
		t.Fatal(err)
	}
	if indexed {
		narrow := bounds
		narrow.Max.Y /= 2
		if frame, err := rt.QueryIndexedSnapshot(ctx, narrow); frame != nil || !errors.Is(err, profile.ErrIndexedSnapshotUnsupported) {
			t.Fatalf("narrow scope unexpectedly used the full-world index: %v", err)
		}
	}
	firstCapture := true
	capture := func(ctx context.Context) ([]entity.View, error) {
		if !indexed {
			return rt.querySupplierSnapshot(ctx, endpoints[0], bounds)
		}
		var frame *profile.IndexedSnapshot
		var err error
		if firstCapture {
			firstCapture = false
			frame, err = rt.QueryIndexedSnapshot(ctx, bounds)
		} else {
			// Isolate individual published-state transitions from ingress retries.
			_, frame, err = rt.captureSupplierSnapshot(ctx, endpoints[0], bounds, true)
		}
		if err != nil {
			return nil, err
		}
		views := make([]entity.View, 0, frame.Len())
		for id := foundation.EntityID(1); id <= 4; id++ {
			if view, found := frame.View(id); found {
				views = append(views, view)
			}
		}
		return views, nil
	}
	read := func() []entity.View {
		t.Helper()
		views, err := capture(ctx)
		if err != nil || len(views) != 3 {
			t.Fatalf("supplier result has %d views: %v", len(views), err)
		}
		return views
	}
	first := read()
	original := rt.supplierDelta.baseline.indexed
	if first[2].Kind != "cell-0" {
		t.Fatal("initial capture chose the weaker duplicate")
	}
	first[0].Components["public"][0] = 'X'
	if err := suppliers[0].feed.ApplyChanges([]mesh.ReplicaChange{{ID: 3}}); err != nil {
		t.Fatal(err)
	}
	second := read()
	if string(second[0].Components["public"]) != "owned" || second[2].Kind != "cell-1" || second[2].Position.X != 1 {
		t.Fatal("delta dropped an alternative owner or aliased returned components")
	}
	if indexed {
		old, found := original.View(3)
		if !found || old.Kind != "cell-0" || old.Position.X != 2 || rt.supplierDelta.baseline.indexed == original {
			t.Fatal("published previous snapshot changed with the supplier delta")
		}
	}
	if frames, changes, resets, falls := rt.SupplierDeltaStats(); frames != 2 || changes != 1 || resets != 2 || falls != 0 {
		t.Fatalf("unexpected complete delta counters: %d/%d/%d/%d", frames, changes, resets, falls)
	}
	for version := foundation.Version(2); version <= 4; version++ {
		next := replica("cell-0", 1, 1, version)
		if err := suppliers[0].feed.ApplyChanges([]mesh.ReplicaChange{{ID: 1, Replica: &next}}); err != nil {
			t.Fatal(err)
		}
	}
	if got := read()[0].Version; got != 4 {
		t.Fatalf("history reset returned old version %d", got)
	}
	if frames, changes, resets, _ := rt.SupplierDeltaStats(); frames != 3 || changes != 1 || resets != 3 {
		t.Fatalf("history did not independently reset only one supplier: %d/%d/%d", frames, changes, resets)
	}
	turnoverOn.Store(reads.Load() + 2)
	var stale *mesh.HTTPError
	if result, err := capture(ctx); result != nil || !errors.As(err, &stale) ||
		stale.Code != "page_stale" || rt.supplierDelta.baseline != nil {
		t.Fatalf("supplier turnover published mixed rows or kept the baseline: %+v %v", result, err)
	}
	if frames, changes, resets, _ := rt.SupplierDeltaStats(); frames != 3 || changes != 1 || resets != 3 {
		t.Fatal("an unverified capture advanced the supplier counters")
	}
	if got := read()[1].Version; got != 12 {
		t.Fatalf("matched a prior incarnation's cached row after replacement: %d", got)
	}
	if newCursorCalls.Load() != 2 {
		t.Fatal("revalidated supplier cohort inherited stale cursors")
	}
	rt.supplierDelta.baseline.expires = time.Now().Add(-time.Second)
	read()
	if newCursorCalls.Load() != 4 {
		t.Fatal("an idle baseline was reused instead of refreshed")
	}
	block.Store(true)
	inflightCtx, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	inflight := make(chan error, 1)
	go func() {
		_, err := capture(inflightCtx)
		inflight <- err
	}()
	select {
	case <-entered:
	case <-inflightCtx.Done():
		t.Fatal("supplier did not start the gated request")
	}
	waiter, done := context.WithCancel(ctx)
	done()
	if _, err := capture(waiter); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled concurrent reader advanced the shared refresh: %v", err)
	}
	close(release)
	if err := <-inflight; err != nil {
		t.Fatalf("waiting reader canceled another capture: %v", err)
	}
	block.Store(false)
	rt.supplierDelta.baseline.runs[0].bytes = supplierRetentionBytes
	newReplica := replica("cell-0", 4, 1, 1)
	if err := suppliers[0].feed.ApplyChanges([]mesh.ReplicaChange{{ID: 4, Replica: &newReplica}}); err != nil {
		t.Fatal(err)
	}
	result, err := capture(ctx)
	if err != nil || len(result) != 4 || result[3].ID != 4 || rt.supplierDelta.baseline != nil {
		t.Fatalf("budget fallback returned stale results or retained the oversized cache: %+v %v", result, err)
	}
	if _, _, _, falls := rt.SupplierDeltaStats(); falls != 1 {
		t.Fatal("complete uncached fallback was not recorded")
	}
}

func TestSupplierIndexedDeltaUsesExactAuthorityAndManifestOrder(t *testing.T) {
	ctx := context.Background()
	left := supplierChange(7, 1, 4, "first")
	left.Replica.View.Position.X = -3
	right := supplierChange(7, 1, 4, "second")
	right.Replica.View.Position.X = 3
	runs := []supplierCachedRun{
		{rows: packSupplierRows([]mesh.ReplicaChange{left})},
		{rows: packSupplierRows([]mesh.ReplicaChange{right})},
	}
	gen1, err := indexSupplierRuns(ctx, runs, nil)
	if err != nil {
		t.Fatal(err)
	}
	first, _ := gen1.View(7)
	if first.Kind != "first" || first.Position.X != -3 {
		t.Fatalf("exact authority tie did not use manifest order: %+v", first)
	}
	right.Replica.View.Version = 5
	runs[1] = supplierCachedRun{rows: packSupplierRows([]mesh.ReplicaChange{right}), changed: []foundation.EntityID{7}}
	gen2, err := indexSupplierRuns(ctx, runs, gen1)
	if err != nil {
		t.Fatal(err)
	}
	winner, _ := gen2.View(7)
	if winner.Kind != "second" || winner.Position.X != 3 {
		t.Fatalf("newer state did not win replay at the same epoch: %+v", winner)
	}
	runs[1] = supplierCachedRun{changed: []foundation.EntityID{7}}
	gen3, err := indexSupplierRuns(ctx, runs, gen2)
	if err != nil {
		t.Fatal(err)
	}
	old, _ := gen2.View(7)
	restored, _ := gen3.View(7)
	if restored.Kind != "first" || restored.Position.X != -3 || old.Kind != "second" || old.Position.X != 3 {
		t.Fatal("a tombstone failed to reveal the retained second choice atomically")
	}
}

func TestSupplierDeltaRejectsRewindMissingDeleteAndDivergence(t *testing.T) {
	makeChange := func(id foundation.EntityID, epoch foundation.Epoch, version foundation.Version, kind string) mesh.ReplicaChange {
		return mesh.ReplicaChange{ID: id, Replica: &ghost.Replica{Owner: "cell", Epoch: epoch, View: entity.View{ID: id, Version: version, Kind: kind}}}
	}
	prior, err := applySupplierFrame(nil, mesh.ReplicaFrame{Sequence: 10, Reset: true,
		Changes: []mesh.ReplicaChange{makeChange(1, 3, 2, "prior"), makeChange(3, 1, 1, "third")}})
	if err != nil {
		t.Fatal(err)
	}
	for _, frame := range []mesh.ReplicaFrame{
		{Sequence: 9, Reset: true},
		{Sequence: 10, Reset: true, Changes: []mesh.ReplicaChange{makeChange(1, 3, 2, "prior")}},
		{Sequence: 11, Base: 9},
		{Sequence: 10, Base: 10, Changes: []mesh.ReplicaChange{makeChange(2, 1, 1, "missing")}},
		{Sequence: 11, Base: 10, Changes: []mesh.ReplicaChange{{ID: 2}}},
		{Sequence: 11, Base: 10, Changes: []mesh.ReplicaChange{makeChange(1, 2, 900, "stale-epoch")}},
		{Sequence: 11, Base: 10, Changes: []mesh.ReplicaChange{makeChange(1, 3, 1, "stale-version")}},
		{Sequence: 11, Base: 10, Changes: []mesh.ReplicaChange{makeChange(1, 3, 2, "different-same-version")}},
	} {
		if _, err := applySupplierFrame(&prior, frame); !errors.Is(err, mesh.ErrObservationLimits) {
			t.Fatalf("accepted malformed or stale delta %+v: %v", frame, err)
		}
	}
	got, err := applySupplierFrame(&prior, mesh.ReplicaFrame{Sequence: 11, Base: 10, Changes: []mesh.ReplicaChange{
		makeChange(1, 4, 1, "new-epoch"), makeChange(2, 1, 1, "new"), {ID: 3},
	}})
	want := []foundation.EntityID{1, 2}
	if err != nil || len(got.rows) != len(want) || got.rows[0].view.ID != 1 || got.rows[1].view.ID != 2 ||
		got.rows[0].epoch != 4 || prior.rows[1].view.ID != 3 {
		t.Fatalf("unexpected validated delta rows: %+v %v", got, err)
	}
	fat := prior
	fat.bytes = supplierRetentionBytes
	if _, err := applySupplierFrame(&fat, mesh.ReplicaFrame{Sequence: 11, Base: 10,
		Changes: []mesh.ReplicaChange{makeChange(2, 1, 1, "exceeds-budget")}}); !errors.Is(err, errSupplierRetentionLimit) {
		t.Fatalf("accepted a delta beyond cumulative byte retention: %v", err)
	}
	full := make([]mesh.ReplicaChange, supplierRetentionRows+1)
	if _, err := applySupplierFrame(nil, mesh.ReplicaFrame{Sequence: 1, Reset: true, Changes: full}); !errors.Is(err, errSupplierRetentionLimit) {
		t.Fatalf("accepted a reset beyond cumulative row retention: %v", err)
	}
}

func TestSupplierRetentionBudgetBoundsAllSuppliersTogether(t *testing.T) {
	for _, limits := range [][2]int{{supplierRetentionRows, 1}, {1, supplierRetentionBytes}} {
		budget := supplierRetentionBudget{}
		if err := budget.add(limits[0], limits[1]); err != nil {
			t.Fatal(err)
		}
		if err := budget.add(1, 1); !errors.Is(err, errSupplierRetentionLimit) ||
			budget.rows != limits[0] || budget.bytes != limits[1] {
			t.Fatalf("failed shared admission changed the budget: %+v %v", budget, err)
		}
	}
}
