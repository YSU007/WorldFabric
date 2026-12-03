package meshnode

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/protocol/mesh"
)

func TestRemoteObservationPagesLargeCoincidentCell(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	entry, remote, config := testMesh(t)
	// Multi-megabyte JSON responses can take longer under the race detector.
	const budget = 10 * time.Second
	entry.observationBudget = budget
	remote.observationBudget = budget
	entry.http.Timeout = budget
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

	runtime, err := profilemesh.New(config, []string{entry.member.Endpoint}, entry.http)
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
		first := append(make([]byte, pagePrefixSpace), "[1]}"...)
		second := append(make([]byte, pagePrefixSpace), "[2]}"...)
		return observation{
			scope: queryObservation, topology: 1, bytes: 8,
			pages: [][]byte{first, second},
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

func TestObservationWireMatchesLegacyResponse(t *testing.T) {
	state := observation{topology: 3}
	checkObservationWire(t, []string(nil), state, "", 1)
	views := []entity.View{{
		ID: 1<<53 + 1, Kind: "<&>\u2028\u2029👾", Position: foundation.Vec2{X: -1.5}, Version: 17,
		Components: map[string][]byte{"quoted\"key": {0, 31, 255}},
	}}
	checkObservationWire(t, views, state, "", 1)
	state.replica = &mesh.ReplicaPageVersion{Generation: "<other&>\u2028", Base: 2, Sequence: 5, Reset: true}
	// len(row)+1 lands exactly on the existing page payload boundary.
	boundary := strings.Repeat("a", pagePayloadLimit-3)
	checkObservationWire(t, []string{boundary}, state, "", 1)
	checkObservationWire(t, []string{boundary, "<&>", "last"}, state, strings.Repeat("c", 32), 2)
	// A larger envelope still uses the common wire limit when it fits the body.
	state.replica.Generation = strings.Repeat("x", pageEnvelopeBudget)
	checkObservationWire(t, []string{"row"}, state, "", 1)
}

func checkObservationWire[T any](t *testing.T, rows []T, state observation, cursor string, pages int) {
	t.Helper()
	expected, payload, err := legacyObservationBodies(rows, state, cursor)
	if err != nil {
		t.Fatal(err)
	}
	current, err := encodeObservation(context.Background(), rows, state)
	if err != nil || current.bytes != payload {
		t.Fatalf("page encoding bytes=%d want=%d err=%v", current.bytes, payload, err)
	}
	if err := current.seal(cursor); err != nil {
		t.Fatal(err)
	}
	if len(current.pages) != pages || len(expected) != pages {
		t.Fatalf("pages=%d legacy=%d want=%d", len(current.pages), len(expected), pages)
	}
	for i, body := range current.pages {
		if len(body) >= mesh.MaxBody || !bytes.Equal(body, expected[i]) {
			t.Fatalf("page %d differs on the wire (actual %d bytes, legacy %d)", i, len(body), len(expected[i]))
		}
	}
}

func TestObservationWireEnforcesPayloadAndResponseLimits(t *testing.T) {
	ctx := context.Background()
	state := observation{topology: 1}
	if _, err := encodeObservation(ctx, []string{strings.Repeat("a", pagePayloadLimit-2)}, state); !errors.Is(err, mesh.ErrObservationLimits) {
		t.Fatalf("oversized item returned %v", err)
	}
	state.bytes = mesh.MaxObservationBytes - mesh.MaxObservationPages*pageEnvelopeBudget - 2
	if _, err := encodeObservation(ctx, []string{""}, state); !errors.Is(err, mesh.ErrObservationLimits) {
		t.Fatalf("oversized snapshot returned %v", err)
	}
	state.bytes = 0
	state.replica = &mesh.ReplicaPageVersion{Generation: strings.Repeat("x", pageEnvelopeBudget)}
	current, err := encodeObservation(ctx, []string{strings.Repeat("a", pagePayloadLimit-3)}, state)
	if err != nil {
		t.Fatal(err)
	}
	if err := current.seal(""); !errors.Is(err, errPageResponseLimit) {
		t.Fatalf("oversized response returned %v", err)
	}
}

func TestObservationWireBoundsRetainedCapacity(t *testing.T) {
	half := strings.Repeat("a", pagePayloadLimit/2)
	encoded, err := encodeObservation(context.Background(), []string{half, half}, observation{topology: 1})
	if err != nil || len(encoded.pages) != 2 {
		t.Fatalf("expected two bounded pages: %d, %v", len(encoded.pages), err)
	}
	for i, page := range encoded.pages {
		if cap(page)-len(page) > pageEnvelopeBudget {
			t.Fatalf("page %d retained %d unused bytes", i, cap(page)-len(page))
		}
	}
}

// legacyObservationBodies encodes the previous per-row RawMessage representation.
func legacyObservationBodies[T any](rows []T, state observation, cursor string) ([][]byte, int, error) {
	var pages [][]json.RawMessage
	var page []json.RawMessage
	var pageBytes, payload int
	for _, row := range rows {
		data, err := json.Marshal(row)
		if err != nil {
			return nil, 0, err
		}
		size := len(data) + 1
		if pageBytes+size > pagePayloadLimit {
			pages = append(pages, page)
			page, pageBytes = nil, 0
		}
		page = append(page, data)
		pageBytes += size
		payload += size
	}
	pages = append(pages, page)
	bodies := make([][]byte, len(pages))
	for i, items := range pages {
		body, err := json.Marshal(mesh.ObservationPage[json.RawMessage]{
			Cursor: cursor, Index: uint32(i), Pages: uint32(len(pages)), TopologyVersion: state.topology,
			Replica: state.replica, Items: items,
		})
		if err != nil {
			return nil, 0, err
		}
		bodies[i] = body
	}
	return bodies, payload, nil
}

func BenchmarkObservationWire100k(b *testing.B) {
	state := observation{topology: 1}
	cursor := strings.Repeat("c", 32)
	views := make([]entity.View, 100_000)
	public := map[string][]byte{"health": []byte("100"), "faction": []byte("123"), "name": []byte("player-12345")}
	for i := range views {
		views[i] = entity.View{
			ID: foundation.EntityID(i + 1), Kind: "player", Version: 42, Components: public,
			Position: foundation.Vec2{X: float64(i%3200) / 10, Y: float64(i%2100) / 10},
		}
	}
	baseline, _, err := legacyObservationBodies(views, state, cursor)
	if err != nil {
		b.Fatal(err)
	}
	var total int64
	for _, body := range baseline {
		total += int64(len(body))
	}
	b.Run("legacy", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(total)
		for range b.N {
			if _, _, err := legacyObservationBodies(views, state, cursor); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("prepared", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(total)
		for range b.N {
			current, err := encodeObservation(context.Background(), views, state)
			if err != nil {
				b.Fatal(err)
			}
			if err := current.seal(cursor); err != nil {
				b.Fatal(err)
			}
		}
	})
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
