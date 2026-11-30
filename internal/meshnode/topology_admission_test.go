package meshnode

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

func writeTopologyAdmission(t *testing.T, ctx context.Context, kv authoritykv.Store, prefix string, layout mesh.Topology, cells ...foundation.CellID) {
	t.Helper()
	type admission struct {
		ChangeID    string              `json:"change_id"`
		FrozenCells []foundation.CellID `json:"frozen_cells"`
	}
	value := struct {
		mesh.Topology
		Admission *admission `json:"admission,omitempty"`
	}{Topology: layout}
	if len(cells) != 0 {
		value.Admission = &admission{ChangeID: "freeze-test", FrozenCells: cells}
	}
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := kv.Transact(ctx, nil, []authoritykv.Write{{Key: prefix + "topology", Data: raw}}); err != nil || !ok {
		t.Fatalf("write topology admission: applied=%t error=%v", ok, err)
	}
}

func TestTopologyAdmissionExcludesWholeQueryAndRetainsHealthyCell(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fixture := newControlledHandoff(t, ctx, authoritykv.NewMemory(), 1, false)
	west, east := fixture.nodes[0], fixture.nodes[1]
	for _, node := range fixture.nodes {
		node.cache = meshreplica.NewCache(32, time.Minute)
		node.config.CacheMaxAge = time.Minute
		node.config.ClientToken = "query-client"
		node.loaded.Store(true)
	}
	top, err := west.currentTopology(ctx)
	if err != nil {
		t.Fatal(err)
	}
	eastMover, err := east.store.Create(ctx, east.identity(), entity.Spec{
		Kind: "east-mover", Position: foundation.Vec2{X: .75}, Velocity: foundation.Vec2{X: .125},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := east.install(eastMover); err != nil {
		t.Fatal(err)
	}
	westRegion := foundation.Bounds{Min: foundation.Vec2{X: -1.5}, Max: foundation.Vec2{X: -.5, Y: handoffCohortWidth}}
	eastRegion := foundation.Bounds{Min: foundation.Vec2{X: .5}, Max: foundation.Vec2{X: 1.5, Y: handoffCohortWidth}}
	if views, err := east.Query(ctx, westRegion); err != nil || len(views) != handoffCohortWidth {
		t.Fatalf("preload remote west ghosts: %d, %v", len(views), err)
	}
	if views, err := west.Query(ctx, eastRegion); err != nil || len(views) != 1 || views[0].Position.X != .75 {
		t.Fatalf("preload remote east ghost: %+v, %v", views, err)
	}
	pageFor := func(scope observationScope) string {
		page, err := east.pages.start(ctx, func(context.Context) (observation, error) {
			first := append(make([]byte, pagePrefixSpace), "[1]}"...)
			second := append(make([]byte, pagePrefixSpace), "[2]}"...)
			return observation{scope: scope, topology: top.value.Version, topologyRevision: top.revision,
				pages: [][]byte{first, second}}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return page.cursor
	}
	queryCursor, replicaCursor := pageFor(queryObservation), pageFor(replicaObservation)
	peerBefore := fixture.peerRequests.Load()
	westHorizon := west.scopeRevision
	writeTopologyAdmission(t, ctx, fixture.kv, fixture.prefix, top.value, west.member.Cell)
	current, err := west.currentTopology(ctx)
	if err != nil || current.revision <= top.revision || current.value.Version != top.value.Version {
		t.Fatalf("same public version did not expose the new revision: %+v, %v", current, err)
	}
	if views, err := east.Query(ctx, top.value.Bounds); !errors.Is(err, errFrozenCell) || views != nil {
		t.Fatalf("mixed query returned partial or cached results: %+v, %v", views, err)
	}
	if views, err := east.Query(ctx, westRegion); !errors.Is(err, errFrozenCell) || views != nil {
		t.Fatalf("frozen query served cached ghosts: %+v, %v", views, err)
	}
	if fixture.peerRequests.Load() != peerBefore {
		t.Fatal("a rejected query contacted a peer")
	}
	if err := west.tick(ctx); !errors.Is(err, errFrozenCell) || west.scopeRevision != westHorizon {
		t.Fatalf("frozen worker consumed its work horizon: %d, %v", west.scopeRevision, err)
	}
	if err := west.ready(ctx); !errors.Is(err, errFrozenCell) {
		t.Fatalf("frozen worker reported data-plane readiness: %v", err)
	}
	if _, err := west.replicaFrame(ctx, mesh.ReplicaRequest{Bounds: westRegion}); !errors.Is(err, errFrozenCell) {
		t.Fatalf("frozen worker served its old feed: %v", err)
	}
	if err := east.tick(ctx); err != nil {
		t.Fatalf("healthy cell did not tick: %v", err)
	}
	if err := east.ready(ctx); err != nil {
		t.Fatalf("healthy cell reported unavailable: %v", err)
	}
	if views, err := west.Query(ctx, eastRegion); err != nil || len(views) != 1 || views[0].Position.X != .875 {
		t.Fatalf("frozen ingress did not relay or kept an old cache: %+v, %v", views, err)
	}
	frame, err := east.replicaFrame(ctx, mesh.ReplicaRequest{Bounds: top.value.Bounds, TopologyVersion: top.value.Version})
	if err != nil || len(frame.Changes) != 1 || frame.Changes[0].ID != eastMover.Authority.Entity ||
		frame.Generation != east.member.Incarnation {
		t.Fatalf("healthy cell did not serve its original feed: %+v, %v", frame, err)
	}

	err = mesh.Call(ctx, east.http, east.member.Endpoint, mesh.QueryPagePath, east.config.ClientToken,
		mesh.QueryPageRequest{PageCursor: mesh.PageCursor{Cursor: queryCursor, Index: 1}}, nil)
	if !statusIs(err, http.StatusConflict, "page_stale") {
		t.Fatalf("query cursor at the old internal revision: %v", err)
	}
	err = mesh.Call(ctx, east.http, east.member.Endpoint, mesh.ReplicaPagePath, east.config.Secret,
		mesh.ReplicaPageRequest{PageCursor: mesh.PageCursor{Cursor: replicaCursor, Index: 1}}, nil)
	if !statusIs(err, http.StatusConflict, "page_stale") {
		t.Fatalf("replica cursor at the old internal revision: %v", err)
	}
	var page mesh.ObservationPage[entity.View]
	err = mesh.Call(ctx, west.http, west.member.Endpoint, mesh.QueryPagePath, west.config.ClientToken,
		mesh.QueryPageRequest{Bounds: eastRegion}, &page)
	if err != nil || page.TopologyVersion != top.value.Version || len(page.Items) != 1 || page.Items[0].Position.X != .875 {
		t.Fatalf("new healthy-region cursor changed wire version or failed: %+v, %v", page, err)
	}
}

func TestTopologyAdmissionDiscardsRacingWorkAtSameVersion(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f := newStandbyProjectionFixture(t, ctx)
	node := f.standby
	top := f.publish(t, ctx, node.member.Node)
	// This worker acts as a regular assigned primary for the tick.
	node.config.Standby = nil
	captured, resume := make(chan struct{}), make(chan struct{})
	defer closeUnlessClosed(resume)
	// The work index has been sampled, but the canonical rows and
	// topology fence are captured together by the next transaction.
	f.kv.beforeRecords = func(ctx context.Context) {
		close(captured)
		select {
		case <-resume:
		case <-ctx.Done():
		}
	}
	done := make(chan error, 1)
	go func() { done <- node.tick(ctx) }()
	select {
	case <-captured:
	case <-ctx.Done():
		t.Fatal("worker did not begin reading its scope")
	}
	writeTopologyAdmission(t, ctx, f.kv, f.prefix, top.value, node.member.Cell)
	close(resume)
	if err := <-done; !errors.Is(err, ErrTopologyChanging) {
		t.Fatalf("work raced with a same-version freeze: %v", err)
	}
	if node.scopeRevision != 0 || node.projectedTopology.Load() != 0 || len(node.localReplicas(top.value.Bounds)) != 0 {
		t.Fatal("work captured across the freeze advanced a published horizon")
	}
	f.kv.beforeRecords = nil
	writeTopologyAdmission(t, ctx, f.kv, f.prefix, top.value)
	views, err := node.Query(ctx, top.value.Bounds)
	if err != nil || len(views) != 1 || views[0].ID != f.record.Authority.Entity ||
		node.known[views[0].ID].revision != f.record.Revision {
		t.Fatalf("first query after same-version thaw lost the stationary row: %+v, %v", views, err)
	}
}

func TestTopologyAdmissionInvalidatesQueryThatRacedWithFreeze(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fixture := newControlledHandoff(t, ctx, authoritykv.NewMemory(), 1, false)
	west, east := fixture.nodes[0], fixture.nodes[1]
	east.cache = meshreplica.NewCache(32, time.Minute)
	top, err := east.currentTopology(ctx)
	if err != nil {
		t.Fatal(err)
	}
	westRegion := foundation.Bounds{
		Min: foundation.Vec2{X: -1.5},
		Max: foundation.Vec2{X: -.5, Y: handoffCohortWidth},
	}
	transport := east.http.Transport
	east.http.Transport = readyTransport(func(req *http.Request) (*http.Response, error) {
		reply, err := transport.RoundTrip(req)
		if req.URL.Path == "/internal/v1/replica" && err == nil && reply.StatusCode == http.StatusOK {
			// The remote cell produced a valid old-generation frame and the
			// router has yet to finish assembling the current response.
			writeTopologyAdmission(t, ctx, fixture.kv, fixture.prefix, top.value, west.member.Cell)
		}
		return reply, err
	})
	views, err := east.Query(ctx, westRegion)
	if views != nil || !errors.Is(err, ErrTopologyChanging) {
		t.Fatalf("a mixing query returned a captured frame after the freeze: %d views, %v", len(views), err)
	}
}
