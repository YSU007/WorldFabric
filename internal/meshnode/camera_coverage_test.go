package meshnode

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/movement"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/profiles/slg"
	"distributed_world_engine/protocol/mesh"
)

func TestCameraCoverageAcrossWorkersAndLegacyPeer(t *testing.T) {
	ctx := context.Background()
	entry, remote, meshConfig := testMesh(t)
	runtime, err := profilemesh.New(meshConfig, []string{entry.member.Endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	conf := slg.DefaultConfig()
	conf.CameraChunkCoverage = true
	conf.Bounds, conf.ChunkSize = meshConfig.Bounds, meshConfig.ChunkSize
	departure := time.Unix(100, 0).UTC()
	conf.Now = func() time.Time { return departure.Add(12 * time.Second) }
	game, err := slg.New(runtime, conf)
	if err != nil {
		t.Fatal(err)
	}
	start, end := foundation.Vec2{X: 8}, foundation.Vec2{X: -8}
	trajectory, err := movement.Build([]foundation.Vec2{start, end}, departure, 1)
	if err != nil {
		t.Fatal(err)
	}
	routeState, err := json.Marshal(struct {
		Version   uint64              `json:"version"`
		Status    slg.MarchStatus     `json:"status"`
		ArrivalAt time.Time           `json:"arrival_at"`
		Waypoints []movement.Waypoint `json:"waypoints"`
	}{1, slg.Marching, departure.Add(16 * time.Second), trajectory.Waypoints})
	if err != nil {
		t.Fatal(err)
	}
	troop, err := remote.Spawn(ctx, entity.Spec{Kind: slg.KindTroop, Position: start, Components: map[string]entity.Component{
		slg.RouteKey: {Public: true, Data: routeState}, slg.OwnerKey: {Public: true, Data: []byte("blue")},
	}})
	if err != nil {
		t.Fatal(err)
	}
	wantResource, err := entry.Spawn(ctx, entity.Spec{Kind: slg.KindResource, Position: foundation.Vec2{X: -4}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := remote.Spawn(ctx, entity.Spec{Kind: slg.KindResource, Position: foundation.Vec2{X: 8}}); err != nil {
		t.Fatal(err)
	}
	mask, err := interest.NewChunkCoverage(foundation.GridCoord{X: -1}, foundation.GridCoord{X: -1}, 4)
	if err != nil {
		t.Fatal(err)
	}
	if err := mask.Set(mask.Origin, mask.Origin); err != nil {
		t.Fatal(err)
	}
	rows, err := runtime.QueryChunkCandidates(ctx, meshConfig.Bounds, mask, slg.KindTroop)
	if err != nil || len(rows) != 2 || rows[0].ID != troop.Entity || rows[1].ID != wantResource.Entity {
		t.Fatalf("shared cluster lost the remote anchor or included out-of-scope static state: %+v, %v", rows, err)
	}
	point := foundation.Vec2{X: -4}
	camera := slg.Camera{Bounds: foundation.Bounds{Min: point, Max: point}}
	requests := []slg.CameraRequest{{Actor: "blue", Camera: camera}, {Actor: "red", Camera: camera}}
	for i := range 510 {
		pos := foundation.Vec2{X: -4 + float64(i+1)/256}
		requests = append(requests, slg.CameraRequest{Actor: "blue", Camera: slg.Camera{Bounds: foundation.Bounds{Min: pos, Max: pos}}})
	}
	snapshot, err := game.CameraSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := make([]slg.Scene, len(requests))
	for i, req := range requests {
		want[i], err = snapshot.Camera(ctx, req.Actor, req.Camera)
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(want[0].Entities) != 2 || len(want[1].Entities) != 1 {
		t.Fatalf("fixture did not establish in-flight and fog state: %+v", want[:2])
	}
	got, err := game.CameraBatch(ctx, requests)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("live compact query differs from the full snapshot: %v", err)
	}

	// Make the live remote connection exhibit the f88e380 strict decoder.
	// Other requests still run against the two original Worker handlers.
	entry.cache = meshreplica.NewCache(meshConfig.CacheLimit, 0)
	var reject, legacyReads atomic.Int64
	original := entry.http.Transport
	entry.http.Transport = readyTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/internal/v1/replica" && req.GetBody != nil {
			body, err := req.GetBody()
			if err != nil {
				return nil, err
			}
			raw, err := io.ReadAll(body)
			body.Close()
			if err != nil {
				return nil, err
			}
			if bytes.Contains(raw, []byte(`"chunk_coverage"`)) {
				reject.Add(1)
				out := httptest.NewRecorder()
				mesh.WriteError(out, http.StatusBadRequest, "invalid_request", "invalid mesh request")
				return out.Result(), nil
			}
			legacyReads.Add(1)
		}
		return original.RoundTrip(req)
	})
	if _, err := runtime.QueryChunkCandidates(ctx, meshConfig.Bounds, mask, slg.KindTroop); !errors.Is(err, profile.ErrCandidateQueryUnsupported) {
		t.Fatalf("mixed Peer capability returned %v", err)
	}
	got, err = game.CameraBatch(ctx, requests)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("mixed Peer fallback differs from the full snapshot: %v", err)
	}
	if reject.Load() < 2 || legacyReads.Load() != 1 {
		t.Fatalf("expected rejected compact requests and a single full capture: compact=%d full=%d", reject.Load(), legacyReads.Load())
	}
}
