package meshnode

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

func TestBoundaryGhostBandsRespectHalfOpenOwnershipFreezeAndCap(t *testing.T) {
	world := foundation.Bounds{Max: foundation.Vec2{X: 11, Y: 10}}
	var assignments []mesh.Assignment
	for i := range 11 {
		assignments = append(assignments, mesh.Assignment{
			Node: foundation.NodeID(fmt.Sprintf("n%02d", i)), Cell: foundation.CellID(fmt.Sprintf("c%02d", i)),
			Bounds: foundation.Bounds{Min: foundation.Vec2{X: float64(i)}, Max: foundation.Vec2{X: float64(i + 1), Y: 10}},
		})
	}
	top, err := newTopology(mesh.Topology{Version: 1, Bounds: world, Assignments: assignments})
	if err != nil {
		t.Fatal(err)
	}
	local := assignments[5]
	cells := func(bands []boundaryBand) []foundation.CellID {
		var ids []foundation.CellID
		for _, band := range bands {
			if !band.bounds.Valid() {
				t.Fatalf("stripe is not finite and closed: %+v", band.bounds)
			}
			ids = append(ids, band.cell)
		}
		return ids
	}
	bands := boundaryBands(top, local, 1)
	if got := cells(bands); !slices.Equal(got, []foundation.CellID{"c04", "c06", "c07"}) ||
		bands[2].bounds.Min.X != 7 || bands[2].bounds.Max.X != 7 {
		t.Fatalf("wrong peer maximum-only or inclusive minimum intersection: %+v", bands)
	}
	top.frozen = map[foundation.CellID]struct{}{"c00": {}, "c02": {}}
	if got := cells(boundaryBands(top, local, math.MaxFloat64)); !slices.Equal(got,
		[]foundation.CellID{"c01", "c03", "c04", "c06", "c07", "c08", "c09", "c10"}) {
		t.Fatalf("large finite margin, frozen assignments or cap failed: %v", got)
	}
	top.frozen = nil
	if got := cells(boundaryBands(top, local, math.MaxFloat64)); !slices.Equal(got,
		[]foundation.CellID{"c00", "c01", "c02", "c03", "c04", "c06", "c07", "c08"}) {
		t.Fatalf("capped neighbors are not deterministic: %v", got)
	}
}

func TestBoundaryGhostRefreshNeverDowngradesSupplierProof(t *testing.T) {
	for _, kind := range []string{"legacy", "capacity", "oversize", "blocked"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			f := newControlledHandoffCohort(t, ctx, authoritykv.NewMemory(), 1, false, 0)
			west, east := f.nodes[0], f.nodes[1]
			east.config.ClientToken = "boundary-ghost-auth"
			npc, err := east.Spawn(ctx, entity.Spec{Kind: "npc", Position: foundation.Vec2{X: .5}})
			if err != nil {
				t.Fatal(err)
			}
			enableBoundaryGhostFixture(west, 1)
			warm := west.http
			client := *warm
			var v5, fallback atomic.Uint64
			client.Transport = readyTransport(func(r *http.Request) (*http.Response, error) {
				switch r.URL.Path {
				case "/internal/v1/replica", mesh.ReplicaPagePath:
					fallback.Add(1)
					return warm.Transport.RoundTrip(r)
				case mesh.LeasedReplicaPath:
					v5.Add(1)
				default:
					return warm.Transport.RoundTrip(r)
				}
				w := httptest.NewRecorder()
				switch kind {
				case "legacy":
					http.NotFound(w, r)
				case "capacity":
					mesh.WriteError(w, http.StatusTooManyRequests, mesh.ReplicaLeaseLimitCode, "fixture")
				case "oversize":
					mesh.WriteError(w, http.StatusServiceUnavailable, "response_limit", "fixture")
				case "blocked":
					<-r.Context().Done()
					return nil, r.Context().Err()
				}
				return w.Result(), nil
			})
			west.http = &client
			var slots [maxBoundaryNeighbors]boundaryGhostSlot
			west.refreshBoundaryGhosts(ctx, &slots, 0)
			if strips := west.boundaryGhosts.current.Load().strips; len(strips) != 0 ||
				v5.Load() != 1 || fallback.Load() != 0 || west.boundaryGhosts.failed.Load() != 1 {
				t.Fatalf("unverified supplier entered background hold: strips=%d v5=%d fallback=%d",
					len(strips), v5.Load(), fallback.Load())
			}
			if kind == "legacy" {
				// The unchanged foreground observation still degrades safely
				// to the original exact query when the Worker holds no proof.
				operation := testObservedOperation(west, 42, 1)
				observed, err := west.observedCache().Begin(operation)
				if err != nil {
					t.Fatal(err)
				}
				defer observed.Abort()
				views, err := west.queryRegions(ctx, mesh.ReplicaRequest{Bounds: east.config.Bounds}, observed)
				if err != nil || len(views) != 1 || views[0].ID != npc.Entity || fallback.Load() != 1 {
					t.Fatalf("foreground exact legacy observation = %+v, %v; fallback=%d", views, err, fallback.Load())
				}
			}
			west.boundaryGhosts.close()
		})
	}
}

func TestBoundaryGhostRefreshRejectsSameVersionTopologyFreezeAfterFetch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f := newControlledHandoffCohort(t, ctx, authoritykv.NewMemory(), 1, false, 0)
	west, east := f.nodes[0], f.nodes[1]
	enableBoundaryGhostFixture(west, 1)
	top, err := west.currentTopology(ctx)
	if err != nil {
		t.Fatal(err)
	}
	warm := west.http
	client := *warm
	var admitted atomic.Bool
	client.Transport = readyTransport(func(r *http.Request) (*http.Response, error) {
		reply, err := warm.Transport.RoundTrip(r)
		if r.URL.Path == mesh.LeasedReplicaPath && err == nil && reply.StatusCode == http.StatusOK {
			writeTopologyAdmission(t, ctx, f.kv, f.prefix, top.value, east.member.Cell)
			current, lookup := west.currentTopology(ctx)
			if lookup != nil || current.revision == top.revision || current.value.Version != top.value.Version {
				t.Errorf("same-version freeze was not adopted: %v", lookup)
			}
			admitted.Store(true)
		}
		return reply, err
	})
	west.http = &client
	var slots [maxBoundaryNeighbors]boundaryGhostSlot
	west.refreshBoundaryGhosts(ctx, &slots, 0)
	if !admitted.Load() || len(west.boundaryGhosts.current.Load().strips) != 0 {
		t.Fatal("uninstalled topology admission or stale leased boundary data")
	}
	if regions, refs := west.boundaryGhosts.cache.Counts(); regions != 0 || refs != 0 {
		t.Fatalf("late old-scope response retained %d regions, %d references", regions, refs)
	}
	if _, err := west.pullBoundaryGhost(ctx, top, boundaryBands(top, top.byCell["west"], 1)[0], &slots[0]); !errors.Is(err, meshreplica.ErrObservationStale) {
		t.Fatalf("old topology scope could start another pull: %v", err)
	}
}

func enableBoundaryGhostFixture(node *Node, margin float64) {
	node.config.CacheMaxAge = time.Second
	node.config.BoundaryGhostMargin = margin
	node.boundaryGhosts = newBoundaryGhosts(node.config.CacheMaxAge, node.enqueueSupplierRelease)
}

func TestBoundaryGhostObservationUsesOnlyCoveredPlainContribution(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f := newControlledHandoffCohort(t, ctx, authoritykv.NewMemory(), 1, false, 0)
	west, east := f.nodes[0], f.nodes[1]
	enableBoundaryGhostFixture(west, 1)
	var ids []foundation.EntityID
	for _, item := range []struct {
		kind string
		x    float64
	}{{"local-interest", .5}, {"outside-query", .8}, {"march", 1.5}} {
		spawned, err := east.Spawn(ctx, entity.Spec{Kind: item.kind, Position: foundation.Vec2{X: item.x}})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, spawned.Entity)
	}
	var slots [maxBoundaryNeighbors]boundaryGhostSlot
	west.refreshBoundaryGhosts(ctx, &slots, 0)
	if hold := west.boundaryGhosts.current.Load().strips["east"]; hold.rows != 2 {
		t.Fatalf("wrong background strip: %+v", hold)
	}
	thin := foundation.Bounds{Min: foundation.Vec2{X: -.5}, Max: foundation.Vec2{X: .6}}
	broad := foundation.Bounds{Min: thin.Min, Max: foundation.Vec2{X: 1.6}}
	for i, tc := range []struct {
		name string
		sel  mesh.ReplicaRequest
		want []foundation.EntityID
		hits uint64
	}{
		{"covered", mesh.ReplicaRequest{Bounds: thin}, ids[:1], 1},
		{"partial", mesh.ReplicaRequest{Bounds: broad}, ids, 1},
		{"global", mesh.ReplicaRequest{Bounds: thin, GlobalKind: "march"}, []foundation.EntityID{ids[0], ids[2]}, 1},
		{"explicit region", mesh.ReplicaRequest{Bounds: thin, Regions: []foundation.Bounds{thin}}, ids[:1], 1},
	} {
		operation := testObservedOperation(west, i+1, 1)
		attempt, err := west.observedCache().Begin(operation)
		if err != nil {
			t.Fatal(err)
		}
		views, err := west.queryRegions(ctx, tc.sel, attempt)
		attempt.Abort()
		var returned []foundation.EntityID
		for _, row := range views {
			returned = append(returned, row.ID)
		}
		if err != nil || !slices.Equal(returned, tc.want) || west.boundaryGhosts.hits.Load() != tc.hits {
			t.Fatalf("%s: IDs=%v hits=%d, want %v hits=%d: %v",
				tc.name, returned, west.boundaryGhosts.hits.Load(), tc.want, tc.hits, err)
		}
	}
	west.boundaryGhosts.close()
}
