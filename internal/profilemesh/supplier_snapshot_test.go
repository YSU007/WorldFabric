package profilemesh

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/protocol/mesh"
)

func TestSupplierSnapshotRejectsChangedCohortAndBoundsCredentials(t *testing.T) {
	for _, mode := range []string{"success", "cluster", "layout", "incarnation", "same incarnation revision", "direct credentials", "stale supplier", "invalid reset"} {
		t.Run(mode, func(t *testing.T) {
			bounds := foundation.Bounds{Min: foundation.Vec2{X: -5, Y: -5}, Max: foundation.Vec2{X: 5, Y: 5}}
			region, err := interest.Rectangle(bounds)
			if err != nil {
				t.Fatal(err)
			}
			config := mesh.Config{World: "world", Space: "space", Bounds: bounds, DurableStickyOwnership: true, ReplicaSupplierSnapshot: true,
				ClientToken: "client", Secret: "peer"}
			var initialReads, redirects, legacyCalls, supplierCalls atomic.Int32
			muxes := []*http.ServeMux{http.NewServeMux(), http.NewServeMux()}
			left, right := httptest.NewServer(muxes[0]), httptest.NewServer(muxes[1])
			defer left.Close()
			defer right.Close()
			urls := []string{left.URL, right.URL}
			manifest := mesh.SupplierSnapshot{ClusterID: 21, TopologyVersion: 3, TopologyRevision: 17}
			for i, mux := range muxes {
				name := fmt.Sprintf("cell-%d", i)
				member := mesh.Member{Node: foundation.NodeID(name), Cell: foundation.CellID(name), Incarnation: name, Endpoint: urls[i]}
				manifest.Suppliers = append(manifest.Suppliers, mesh.SnapshotSupplier{Member: member, Revision: int64(18 + i)})
				mux.HandleFunc("POST "+mesh.ReplicaPagePath, func(w http.ResponseWriter, r *http.Request) {
					supplierCalls.Add(1)
					var request mesh.ReplicaPageRequest
					if !mesh.Authorized(r, config.Secret) || mesh.Decode(w, r, &request) != nil || request.SupplierFence == nil ||
						request.SupplierFence.World != config.World || request.SupplierFence.Space != config.Space ||
						request.SupplierFence.ClusterID != manifest.ClusterID || request.SupplierFence.TopologyRevision != manifest.TopologyRevision ||
						request.SupplierFence.MemberRevision != int64(18+i) || request.TopologyVersion != manifest.TopologyVersion || request.Bounds != bounds {
						t.Error("supplier did not get an exact fenced request")
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					if mode == "stale supplier" && i == 1 {
						w.Header().Set("Location", left.URL+"/untrusted-redirect")
						w.WriteHeader(http.StatusTemporaryRedirect)
						return
					}
					change := mesh.ReplicaChange{ID: 1, Replica: &ghost.Replica{
						Owner: member.Cell, Epoch: 2, View: entity.View{ID: 1, Kind: name, Version: 3},
					}}
					mesh.WriteJSON(w, http.StatusOK, mesh.ObservationPage[mesh.ReplicaChange]{
						Pages: 1, TopologyVersion: manifest.TopologyVersion, Items: []mesh.ReplicaChange{change},
						Replica: &mesh.ReplicaPageVersion{Generation: member.Incarnation, Reset: mode != "invalid reset" || i == 0},
					})
				})
			}
			for _, mux := range muxes {
				mux.HandleFunc("POST "+mesh.SupplierSnapshotPath, func(w http.ResponseWriter, r *http.Request) {
					var request mesh.SupplierSnapshotRequest
					if !mesh.Authorized(r, config.Secret) || mesh.Decode(w, r, &request) != nil || request.Bounds != bounds ||
						request.World != config.World || request.Space != config.Space {
						t.Error("manifest did not get a trusted full-world request")
					}
					out := manifest
					out.Suppliers = append([]mesh.SnapshotSupplier(nil), manifest.Suppliers...)
					if initialReads.Add(1)%2 == 0 {
						switch mode {
						case "cluster":
							out.ClusterID++
						case "layout":
							out.TopologyRevision++
						case "incarnation":
							out.Suppliers[1].Incarnation += "-replaced"
						case "same incarnation revision":
							out.Suppliers[1].Revision++
						}
					}
					mesh.WriteJSON(w, http.StatusOK, out)
				})
				mux.HandleFunc("POST "+mesh.QueryPagePath, func(w http.ResponseWriter, r *http.Request) {
					legacyCalls.Add(1)
					if !mesh.Authorized(r, config.ClientToken) {
						t.Error("legacy fallback got peer credentials")
					}
					mesh.WriteJSON(w, http.StatusOK, mesh.ObservationPage[entity.View]{
						Pages: 1, TopologyVersion: 3, Items: []entity.View{{ID: 2, Kind: "legacy"}},
					})
				})
				mux.HandleFunc("POST /untrusted-redirect", func(w http.ResponseWriter, r *http.Request) { redirects.Add(1) })
			}
			if mode == "direct credentials" {
				urls = urls[:1]
			}
			runtime, err := New(config, urls, left.Client())
			if err != nil {
				t.Fatal(err)
			}
			// A single ingress invocation makes before/after races deterministic.
			if mode == "direct credentials" {
				views, err := runtime.QuerySnapshot(context.Background(), region)
				if err != nil || len(views) != 1 || views[0].ID != 2 || supplierCalls.Load() != 0 || legacyCalls.Load() != 1 || runtime.SupplierSnapshots() != 0 {
					t.Fatalf("unexpected proxy fallback: %+v, %v, supplier calls %d", views, err, supplierCalls.Load())
				}
				return
			}
			views, err := runtime.querySupplierSnapshot(context.Background(), left.URL, bounds)
			if mode == "success" {
				if err != nil || len(views) != 1 || views[0].Kind != "cell-0" || supplierCalls.Load() != 2 {
					t.Fatalf("snapshot did not preserve the original tie order: %+v, %v", views, err)
				}
			} else if err == nil || len(views) != 0 || legacyCalls.Load() != 0 || redirects.Load() != 0 {
				t.Fatalf("unexpected partial snapshot, fallback or redirected credential: %+v, %v", views, err)
			}
		})
	}
}

func TestSupplierSnapshotCancelsRemainingSuppliers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	started, canceled := make(chan struct{}), make(chan struct{})
	left := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-started:
			mesh.WriteError(w, http.StatusConflict, "page_stale", "supplier moved")
		case <-r.Context().Done():
		}
	}))
	defer left.Close()
	right := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Read the body before waiting so net/http can observe the peer close.
		var request mesh.ReplicaPageRequest
		if err := mesh.Decode(w, r, &request); err != nil {
			t.Error(err)
			return
		}
		close(started)
		select {
		case <-r.Context().Done():
			close(canceled)
		case <-ctx.Done():
		}
	}))
	defer right.Close()
	config := mesh.Config{World: "world", Space: "space", Secret: "peer", ClientToken: "client"}
	runtime, err := New(config, []string{left.URL, right.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	suppliers := []mesh.SnapshotSupplier{
		{Member: mesh.Member{Node: "a", Cell: "a", Endpoint: left.URL, Incarnation: "old"}, Revision: 2},
		{Member: mesh.Member{Node: "b", Cell: "b", Endpoint: right.URL, Incarnation: "other"}, Revision: 3},
	}
	manifest := mesh.SupplierSnapshot{ClusterID: 1, TopologyVersion: 1, TopologyRevision: 1, Suppliers: suppliers}
	views, err := runtime.pullSupplierSnapshot(ctx, config.Bounds, manifest)
	var stale *mesh.HTTPError
	if len(views) != 0 || !errors.As(err, &stale) || stale.Code != "page_stale" {
		t.Fatalf("expected failed snapshot with no views, got %d and %v", len(views), err)
	}
	select {
	case <-canceled:
	case <-ctx.Done():
		t.Fatal("peer request was not canceled")
	}
}
