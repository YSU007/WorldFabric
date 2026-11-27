package meshnode

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

func testObservedOperation(n *Node, id int, serial uint64) mesh.ObserverOperation {
	return mesh.ObserverOperation{World: n.config.World, Space: n.config.Space, ID: fmt.Sprintf("%032x", id),
		Serial: serial, ValidUntilUnixMS: time.Now().Add(8 * time.Second).UnixMilli()}
}

func TestObservedQueryClearsOldIncarnationAndRetainsNewScope(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entry, remote, config := testMesh(t)
	entry.config.CacheMaxAge = 0
	auth, err := remote.Spawn(ctx, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: 5}})
	if err != nil {
		t.Fatal(err)
	}
	old := mesh.ObservedQuery{ObserverOperation: testObservedOperation(entry, 1, 1), Bounds: config.Bounds}
	var views []entity.View
	if err := mesh.Call(ctx, entry.http, entry.member.Endpoint, mesh.ObservedQueryPath, config.ClientToken, old, &views); !statusIs(err, http.StatusUnauthorized, "unauthorized") {
		t.Fatalf("public credential reached retained observations: %v", err)
	}
	if entry.observed.Load() != nil {
		t.Fatal("unauthorized request allocated retained state")
	}
	if err := mesh.Call(ctx, entry.http, entry.member.Endpoint, mesh.ObservedQueryPath, config.Secret, old, &views); err != nil ||
		len(views) != 1 || views[0].ID != auth.Entity {
		t.Fatalf("missing old incarnation view: %v, %v", views, err)
	}

	member := remote.member
	member.Incarnation = "replacement"
	feed := meshreplica.NewFeed(member.Incarnation, 4)
	if err := feed.Publish([]ghost.Replica{{Epoch: 2, Owner: member.Cell,
		View: entity.View{ID: auth.Entity, Kind: "unit", Position: foundation.Vec2{X: 6}, Version: 2}}}); err != nil {
		t.Fatal(err)
	}
	replacement := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/internal/v1/replica" {
			http.NotFound(w, r)
			return
		}
		var selected mesh.ReplicaRequest
		if !readRequest(w, r, config.Secret, &selected) {
			return
		}
		if selected.After != 0 || selected.Generation != "" {
			t.Errorf("replacement inherited the old cursor: %+v", selected)
		}
		frame, err := feed.Frame(selected)
		writeResult(w, frame, err)
	}))
	defer replacement.Close()
	member.Endpoint = replacement.URL
	if err := remote.directory.Unregister(ctx, remote.identity()); err != nil {
		t.Fatal(err)
	}
	if err := remote.directory.Register(ctx, member); err != nil {
		t.Fatal(err)
	}
	fresh := mesh.ObservedQuery{ObserverOperation: testObservedOperation(entry, 2, 1), Bounds: config.Bounds}
	if err := mesh.Call(ctx, entry.http, entry.member.Endpoint, mesh.ObservedQueryPath, config.Secret, fresh, &views); err != nil ||
		len(views) != 1 || views[0].Position.X != 6 || views[0].Version != 2 {
		t.Fatalf("missing replacement view: %v, %v", views, err)
	}
	if err := mesh.Call(ctx, entry.http, entry.member.Endpoint, mesh.ReleaseObserverPath, config.Secret,
		testObservedOperation(entry, 1, 2), nil); err != nil {
		t.Fatal(err)
	}
	if regions, refs := entry.observedCache().Counts(); regions != 1 || refs != 1 {
		t.Fatalf("old incarnation or observer affected replacement: %d/%d", regions, refs)
	}
}

func TestObservedQueryDiscardsInFlightScopeOnSameVersionFreeze(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fixture := newControlledHandoff(t, ctx, authoritykv.NewMemory(), 1, false)
	west, east := fixture.nodes[0], fixture.nodes[1]
	top, err := east.currentTopology(ctx)
	if err != nil {
		t.Fatal(err)
	}
	region := foundation.Bounds{Min: foundation.Vec2{X: -1.5}, Max: foundation.Vec2{X: -.5, Y: handoffCohortWidth}}
	op := mesh.ObservedQuery{ObserverOperation: testObservedOperation(east, 1, 1), Bounds: region}
	encoded, err := json.Marshal(op)
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodPost, mesh.ObservedQueryPath, bytes.NewReader(encoded)).WithContext(ctx)
	r.Header.Set("Authorization", "Bearer "+east.config.Secret)

	transport := east.http.Transport
	east.http.Transport = readyTransport(func(req *http.Request) (*http.Response, error) {
		reply, err := transport.RoundTrip(req)
		if req.URL.Path == mesh.LeasedReplicaPath && err == nil && reply.StatusCode == http.StatusOK {
			writeTopologyAdmission(t, ctx, fixture.kv, fixture.prefix, top.value, west.member.Cell)
		}
		return reply, err
	})

	recorder := httptest.NewRecorder()
	east.Handler().ServeHTTP(recorder, r)
	current := east.topology.Load()
	var rejection mesh.HTTPError
	if recorder.Code != http.StatusConflict || current.value.Version != top.value.Version ||
		current.revision <= top.revision || json.Unmarshal(recorder.Body.Bytes(), &rejection) != nil ||
		rejection.Code != "stale_authority" {
		t.Fatalf("same-version freeze returned old data: HTTP %d, body %s, rev %d->%d",
			recorder.Code, recorder.Body.String(), top.revision, current.revision)
	}
	if regions, refs := east.observedCache().Counts(); regions != 0 || refs != 0 {
		t.Fatalf("same-version freeze committed stale references: %d/%d", regions, refs)
	}
}
