package meshnode

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/protocol/mesh"
)

func TestRemoteObservationPagesLargeCoincidentCell(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	entry, remote, config := testMesh(t)
	t.Cleanup(entry.pages.clear)
	t.Cleanup(remote.pages.clear)
	payload := bytes.Repeat([]byte("r"), entity.MaxComponentBytes)
	spec := entity.Spec{
		Kind: "coincident", Position: foundation.Vec2{X: 3},
		Components: map[string]entity.Component{"payload": {Data: payload, Public: true}},
	}
	const count = 100
	const firstID foundation.EntityID = 1<<53 + 1
	for i := range count {
		if err := remote.space.SpawnAssigned(ctx, firstID+foundation.EntityID(i), spec); err != nil {
			t.Fatal(err)
		}
	}
	if err := remote.space.Apply(ctx, entity.Command{Target: firstID, Kind: entity.SetComponent, Key: "origin",
		Component: entity.Component{Public: true, Data: []byte("new authority")},
	}); err != nil {
		t.Fatal(err)
	}
	if err := remote.publish(); err != nil {
		t.Fatal(err)
	}
	local := entity.Spec{Kind: "older", Position: foundation.Vec2{X: -3}}
	if err := entry.space.SpawnAssigned(ctx, firstID, local); err != nil {
		t.Fatal(err)
	}
	if err := entry.space.SpawnAssigned(ctx, firstID+count, local); err != nil {
		t.Fatal(err)
	}
	if err := entry.publish(); err != nil {
		t.Fatal(err)
	}
	req := mesh.ReplicaRequest{Bounds: config.Bounds, TopologyVersion: 1}
	var tooBig mesh.ReplicaFrame
	if err := mesh.Call(ctx, entry.http, remote.member.Endpoint, "/internal/v1/replica", config.Secret, req, &tooBig); !mesh.ResponseLimited(err) {
		t.Fatalf("legacy replica frame unexpectedly fit: %v", err)
	}

	runtime, err := profilemesh.New(config, []string{entry.member.Endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	world, err := interest.Rectangle(config.Bounds)
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	views, err := runtime.Query(ctx, world)
	elapsed := time.Since(started)
	if err != nil {
		t.Fatal(err)
	}
	if len(views) != count+1 || views[0].Version != 2 ||
		string(views[0].Components["origin"]) != "new authority" || views[count].Kind != "older" {
		t.Fatalf("observed %d views, cross-cell duplicate did not resolve", len(views))
	}
	for i, view := range views[:count] {
		if view.ID != firstID+foundation.EntityID(i) || view.Position != spec.Position || !bytes.Equal(view.Components["payload"], payload) {
			t.Fatalf("missing or invalid same-position view at index %d", i)
		}
	}
	// The bounded candidate flow exercises both the oversized peer frame
	// and the oversized entry response. The same entries are outside this
	// camera rectangle and are included solely by their requested kind.
	camera := foundation.Bounds{Min: foundation.Vec2{X: -4}, Max: foundation.Vec2{X: -2}}
	paged, err := runtime.QueryCandidates(ctx, []foundation.Bounds{camera}, spec.Kind)
	if err != nil || !reflect.DeepEqual(paged, views) {
		t.Fatalf("candidate page omitted a remote replica or chose its older duplicate: views=%d, err=%v", len(paged), err)
	}
	staticOnly, err := runtime.QueryCandidates(ctx, []foundation.Bounds{camera}, "")
	if err != nil || len(staticOnly) != 2 || staticOnly[0].Kind != "older" {
		t.Fatalf("static-only viewport did not scope its candidate cells: views=%d, err=%v", len(staticOnly), err)
	}
	unauthorized := mesh.CandidatePageRequest{Bounds: camera, Regions: []foundation.Bounds{camera}}
	if err := mesh.Call(ctx, entry.http, entry.member.Endpoint, mesh.CandidateQueryPath, config.ClientToken, unauthorized, nil); !statusIs(err, http.StatusUnauthorized, "unauthorized") {
		t.Fatalf("public credential reached unprojected candidates: %v", err)
	}
	body, err := json.Marshal(views)
	if err != nil || len(body) <= mesh.MaxBody || remote.load.wireBytes.Load() <= mesh.MaxBody {
		t.Fatalf("expected payload and remote reassembly above legacy frame limit: %d / %d, %v",
			len(body), remote.load.wireBytes.Load(), err)
	}
	entry.pages.mu.Lock()
	if n := len(entry.pages.retained); n != 0 {
		t.Errorf("runtime did not release entry cursor: %d still live", n)
	}
	entry.pages.mu.Unlock()
	remote.pages.mu.Lock()
	if n := len(remote.pages.retained); n != 0 {
		t.Errorf("entry did not release peer cursor: %d still live", n)
	}
	remote.pages.mu.Unlock()
	t.Logf("reassembled %d public JSON bytes and %d remote wire bytes in %s", len(body), remote.load.wireBytes.Load(), elapsed)

	var first mesh.ObservationPage[entity.View]
	if err := mesh.Call(ctx, entry.http, entry.member.Endpoint, mesh.QueryPagePath, config.ClientToken,
		mesh.QueryPageRequest{Bounds: config.Bounds}, &first,
	); err != nil {
		t.Fatal(err)
	}
	if first.Cursor == "" || first.Pages != 2 || first.TopologyVersion != 1 {
		t.Fatalf("unexpected first page metadata: cursor=%q pages=%d version=%d", first.Cursor, first.Pages, first.TopologyVersion)
	}
	next := mesh.PageCursor{Cursor: first.Cursor, Index: 1}
	var page, replay mesh.ObservationPage[entity.View]
	read := func(path, key string, output any) error {
		return mesh.Call(ctx, entry.http, entry.member.Endpoint, path, key, next, output)
	}
	if err := read(mesh.QueryPagePath, config.Secret, &page); !statusIs(err, http.StatusUnauthorized, "unauthorized") {
		t.Fatalf("wrong token fetched public cursor: %v", err)
	}
	if err := read(mesh.ReplicaPagePath, config.Secret, nil); !statusIs(err, http.StatusConflict, "page_stale") {
		t.Fatalf("public cursor reused in peer scope: %v", err)
	}
	if err := read(mesh.CandidatePagePath, config.Secret, nil); !statusIs(err, http.StatusConflict, "page_stale") {
		t.Fatalf("public cursor reused in candidate scope: %v", err)
	}
	// This local entity sorts onto the final page. Change it after the
	// first page to ensure the remainder uses the captured projection.
	if err := entry.space.Apply(ctx, entity.Command{Target: firstID + count, Kind: entity.SetComponent, Key: "after",
		Component: entity.Component{Public: true, Data: []byte("changed after capture")},
	}); err != nil {
		t.Fatal(err)
	}
	if err := read(mesh.QueryPagePath, config.ClientToken, &page); err != nil {
		t.Fatal(err)
	}
	if err := read(mesh.QueryPagePath, config.ClientToken, &replay); err != nil || !reflect.DeepEqual(page, replay) {
		t.Fatalf("cursor replay changed contents: %v", err)
	}
	if got := append(first.Items, page.Items...); !reflect.DeepEqual(got, views) {
		t.Fatal("raw pages did not match runtime query")
	}

	top, err := newTopology(mesh.Topology{Version: 2, Bounds: config.Bounds, Assignments: config.Assignments})
	if err != nil {
		t.Fatal(err)
	}
	entry.topology.Store(top)
	if err := read(mesh.QueryPagePath, config.ClientToken, nil); !statusIs(err, http.StatusConflict, "page_stale") {
		t.Fatalf("old cursor survived topology advancement: %v", err)
	}
}

func TestObservationCursorCapacityExpiryAndCanceledCapture(t *testing.T) {
	var cursors observationPages
	t.Cleanup(cursors.clear)
	ctx := context.Background()
	build := func(ctx context.Context) (observation, error) {
		return observation{
			scope: queryObservation, topology: 1, bytes: 8,
			pages: [][]json.RawMessage{{json.RawMessage("1")}, {json.RawMessage("2")}},
		}, ctx.Err()
	}
	for range observationSlots {
		if _, err := cursors.start(ctx, build); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := cursors.start(ctx, build); !errors.Is(err, errPageBusy) {
		t.Fatalf("capacity did not reject another capture: %v", err)
	}
	cursors.mu.Lock()
	for token, value := range cursors.retained {
		value.expires = time.Now().Add(-time.Second)
		cursors.retained[token] = value
	}
	cursors.mu.Unlock()
	if _, err := cursors.start(ctx, build); err != nil {
		t.Fatalf("expired captures still occupied a slot: %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	defer cancel()
	if _, err := cursors.start(cancelled, func(ctx context.Context) (observation, error) {
		cancel()
		return build(ctx)
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled capture returned %v", err)
	}
	if cursors.active != 0 || len(cursors.retained) != 1 || cursors.bytes != 8 {
		t.Fatal("expired or canceled capture retained capacity")
	}
}

func statusIs(err error, code int, kind string) bool {
	var status *mesh.HTTPError
	return errors.As(err, &status) && status.Status == code && status.Code == kind
}

func TestObservationCaptureReservesConcurrentEncodingBudget(t *testing.T) {
	var cursors observationPages
	t.Cleanup(cursors.clear)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	started, done := make(chan struct{}, observationBuilds), make(chan error, observationBuilds)
	build := func(ctx context.Context) (observation, error) {
		started <- struct{}{}
		<-ctx.Done()
		return observation{}, ctx.Err()
	}
	for range observationBuilds {
		go func() {
			_, err := cursors.start(ctx, build)
			done <- err
		}()
		select {
		case <-started:
		case err := <-done:
			t.Fatalf("capture stopped unexpectedly: %v", err)
		case <-ctx.Done():
			t.Fatal("capture did not acquire a slot")
		}
	}
	if _, err := cursors.start(ctx, build); !errors.Is(err, errPageBusy) {
		t.Fatalf("additional capture exceeded reservations: %v", err)
	}
	cancel()
	for range observationBuilds {
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("capture cancellation returned %v", err)
		}
	}
}
