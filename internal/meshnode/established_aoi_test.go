package meshnode

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/workload"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeEstablishedAOIScopesSetupTrafficAndKeepsFormalRounds(t *testing.T) {
	store := os.Getenv("DWE_TEST_ETCD")
	if store == "" {
		t.Skip("set DWE_TEST_ETCD to isolated etcd voters")
	}
	for _, template := range []struct {
		name        string
		enabled     bool
		failCapture bool
	}{{"established", true, false}, {"setup_failure", true, true}, {"cold", false, false}} {
		t.Run(template.name, func(t *testing.T) {
			ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			space, err := randomID()
			if err != nil {
				t.Fatal(err)
			}
			const workers, rounds, population = 2, 3, 8
			const interval = time.Second
			bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
			cfg := mesh.Config{World: "benchmark-aoi", Space: foundation.SpaceID(space), Bounds: bounds,
				StoreEndpoints: strings.Split(store, ","), Secret: "test-peer", ClientToken: "test-client", AdminToken: "test-admin",
				ChunkSize: 8, IndexSize: 4, TickInterval: 25 * time.Millisecond,
				EventLimit: 16, HistoryLimit: 64, CacheLimit: 32, CacheMaxAge: time.Second,
				DurableStickyOwnership: true, ScopedWorkIndex: true, RevisionedWorkIndex: true, DurableSetupSpawnBatch: true,
				ReplicaSupplierSnapshot: true, ReplicaSupplierSnapshotDelta: true}
			for i := range workers {
				id := fmt.Sprintf("worker-%d", i)
				cfg.Assignments = append(cfg.Assignments, mesh.Assignment{Node: foundation.NodeID(id), Cell: foundation.CellID(id),
					Bounds: foundation.Bounds{Min: foundation.Vec2{X: float64(16 * i)},
						Max: foundation.Vec2{X: float64(16 * (i + 1)), Y: 32}}})
			}
			type exchange struct {
				path, generation string
				at               int64
				sent, received   uint64
			}
			var raw []exchange
			var mu sync.Mutex
			var endpoints []string
			for _, assignment := range cfg.Assignments {
				server := httptest.NewUnstartedServer(http.NotFoundHandler())
				t.Cleanup(server.Close)
				endpoint := "http://" + server.Listener.Addr().String()
				node, err := New(ctx, cfg, assignment.Node, endpoint, "", nil)
				if err != nil {
					t.Fatal(err)
				}
				live, cancelNode := context.WithCancel(ctx)
				done := make(chan error, 1)
				go func() { done <- node.Run(live) }()
				t.Cleanup(func() {
					cancelNode()
					<-done
					closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					defer cancel()
					if err := node.Close(closeCtx); err != nil {
						t.Error(err)
					}
				})
				handler := node.Handler()
				server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					path := r.URL.Path
					if path != mesh.SetupProjectionPath && path != mesh.SupplierSnapshotPath && path != mesh.ReplicaPagePath {
						handler.ServeHTTP(w, r)
						return
					}
					event := exchange{path: path, at: time.Now().UnixNano()}
					body, err := io.ReadAll(r.Body)
					if err != nil {
						t.Error(err)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					r.Body = io.NopCloser(bytes.NewReader(body))
					event.sent = uint64(len(body))
					if path == mesh.ReplicaPagePath {
						var request mesh.ReplicaPageRequest
						if err := json.Unmarshal(body, &request); err != nil {
							t.Error(err)
						}
						event.generation = request.Generation
					}
					response := httptest.NewRecorder()
					if template.failCapture && path == mesh.SupplierSnapshotPath {
						mesh.WriteError(response, http.StatusServiceUnavailable, "not_ready", "injected setup capture failure")
					} else {
						handler.ServeHTTP(response, r)
					}
					event.received = uint64(response.Body.Len())
					mu.Lock()
					raw = append(raw, event)
					mu.Unlock()
					for name, values := range response.Header() {
						w.Header()[name] = values
					}
					w.WriteHeader(response.Code)
					_, _ = w.Write(response.Body.Bytes())
				})
				server.Start()
				endpoints = append(endpoints, endpoint)
			}
			path := filepath.Join(t.TempDir(), "mesh.json")
			encoded, err := json.Marshal(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, encoded, 0o600); err != nil {
				t.Fatal(err)
			}
			var marker int64
			report, err := workload.Run(ctx, workload.Config{Scenario: "mmo", Distribution: "walk",
				Entities: population, Movers: 2, Observers: 2, Seed: 42, BatchAOI: true,
				MeshPath: path, Worlds: endpoints, MMOSetupSpawnBatch: true, MMOEstablishedAOI: template.enabled,
				Duration: rounds * interval, RoundInterval: interval, WorkloadStarted: func(start time.Time) error {
					marker = start.UnixNano()
					return nil
				}})
			warm := report.MMOEstablishedAOI
			if template.failCapture {
				op := report.Setup.Operations["establish_aoi_frame"]
				if err == nil || warm == nil || warm.Error == "" || warm.HTTP.Requests == 0 || warm.HTTP.ResponsePayloadBytes == 0 ||
					op.Attempts != 1 || op.Errors != 1 || marker != 0 || report.WorkloadStartedUnixNS != 0 ||
					report.RoundsCompleted != 0 || report.Workload.Attempts != 0 {
					t.Fatalf("failed setup frame produced formal work or lost its evidence: err=%v warm=%+v report=%+v", err, warm, report)
				}
				return
			}
			formal := report.Workload.Operations
			if err != nil || marker != report.WorkloadStartedUnixNS || report.Workload.ElapsedNS != int64(rounds*interval) ||
				report.RoundsCompleted != rounds || report.RoundsRequested != rounds || report.SupplierSnapshots != rounds ||
				formal["observation_frame"].Attempts != rounds || formal["input"].Attempts != rounds*2 ||
				formal["observe"].Attempts != rounds*2 || formal["establish_aoi_frame"].Attempts != 0 || report.Workload.Errors != 0 {
				t.Fatalf("formal offer changed: err=%v report=%+v", err, report)
			}
			if !template.enabled {
				if warm != nil || report.MMOFirstFrameSupplier != nil || report.SupplierDelta.Resets < workers {
					t.Fatalf("default mode ran warm setup: %+v", report)
				}
				return
			}
			first := report.MMOFirstFrameSupplier
			if warm == nil || warm.Rows != population || warm.ProjectionRevision != report.MMOSetupProjectionRevision ||
				warm.FinishedUnixNS > marker || first == nil || first.Snapshots != 1 || first.Delta.Frames != workers ||
				first.Delta.Resets != 0 || report.Setup.Operations["establish_aoi_frame"].LatencyNS.P50 != warm.ElapsedNS {
				t.Fatalf("warm capture or first formal frame is missing: warm=%+v first=%+v", warm, first)
			}
			var rawHTTP workload.HTTPMetrics
			var projection, resets, firstCursors int
			mu.Lock()
			for _, event := range raw {
				switch {
				case event.path == mesh.SetupProjectionPath && event.at < warm.StartedUnixNS:
					projection++
				case event.at >= warm.StartedUnixNS && event.at <= warm.FinishedUnixNS:
					rawHTTP.Requests++
					rawHTTP.RequestPayloadBytes += event.sent
					rawHTTP.ResponsePayloadBytes += event.received
					if event.path == mesh.ReplicaPagePath && event.generation == "" {
						resets++
					}
				case event.path == mesh.ReplicaPagePath && event.at >= marker && event.at < marker+int64(interval):
					if event.generation != "" {
						firstCursors++
					}
				}
			}
			mu.Unlock()
			if projection < workers || resets != workers || firstCursors != workers ||
				rawHTTP.Requests != warm.HTTP.Requests || rawHTTP.RequestPayloadBytes != warm.HTTP.RequestPayloadBytes ||
				rawHTTP.ResponsePayloadBytes != warm.HTTP.ResponsePayloadBytes {
				t.Fatalf("setup timing or raw traffic mismatched: projection=%d resets=%d first cursors=%d raw=%+v reported=%+v",
					projection, resets, firstCursors, rawHTTP, warm.HTTP)
			}
			t.Logf("setup barrier preceded %d fenced resets (%d/%d request/response payload bytes); all %d formal captures completed",
				resets, rawHTTP.RequestPayloadBytes, rawHTTP.ResponsePayloadBytes, rounds)
		})
	}
}
