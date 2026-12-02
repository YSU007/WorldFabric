package distributed_test

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"math/bits"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeChunkSetAOISkipsUnselectedWorker(t *testing.T) {
	t.Run("rectangles", func(t *testing.T) { testNativeChunkSetAOISkipsUnselectedWorker(t, false) })
	t.Run("bitmap", func(t *testing.T) { testNativeChunkSetAOISkipsUnselectedWorker(t, true) })
}

func testNativeChunkSetAOISkipsUnselectedWorker(t *testing.T, bitmap bool) {
	t.Helper()
	const chunkSize = 8
	westChunk, eastChunk := foundation.GridCoord{X: -2}, foundation.GridCoord{X: 2, Y: 1}
	coords := []foundation.GridCoord{westChunk, eastChunk}
	worldMinX := -32.0
	if bitmap {
		// Add only western chunks to exceed the rectangle budget, leaving
		// the middle of the envelope entirely unselected.
		for i := range profile.MaxCandidateRegions {
			coords = append(coords, foundation.GridCoord{X: -3 - int64(i), Y: -1})
		}
		last := coords[len(coords)-1]
		worldMinX = float64(last.X) * chunkSize
		if _, err := interest.NewChunkCoverage(last, eastChunk, chunkSize); err != nil {
			t.Fatalf("bitmap fixture exceeds the coverage budget: %v", err)
		}
	}
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.ChunkSize = chunkSize
		config.Bounds.Min.X = worldMinX
		config.Assignments[0].Bounds.Min.X = worldMinX
		config.Assignments[0].Bounds.Max.X = -8
		config.Assignments[1].Bounds.Min.X = 8
		config.Assignments = append(config.Assignments, mesh.Assignment{Cell: "middle", Node: "middle",
			Bounds: foundation.Bounds{
				Min: foundation.Vec2{X: -8, Y: config.Bounds.Min.Y},
				Max: foundation.Vec2{X: 8, Y: config.Bounds.Max.Y},
			}})
	})
	addrs := authorityAddresses(t, 2)
	middle := "http://" + addrs[0]
	middleProcess := startGeometryWorker(c, "middle-chunk-set", "middle", middle, c.store)
	c.westProcess.stop()
	c.westProcess = c.startWorkerAtStore("west-chunk-set", "west", c.store, "-ops-listen", addrs[1])
	westOps := "http://" + addrs[1]

	var stateless, retained atomic.Bool
	client := *c.client
	client.Transport = guardedInputTransport{RoundTripper: c.client.Transport,
		afterResponse: func(req *http.Request, response *http.Response) error {
			if response.StatusCode != http.StatusOK {
				return nil
			}
			var seen *atomic.Bool
			switch req.URL.Path {
			case mesh.CandidateQueryPath, mesh.CandidatePagePath:
				seen = &stateless
			case mesh.ObservedCandidateQueryPath:
				seen = &retained
			default:
				return nil
			}
			body, err := req.GetBody()
			if err != nil {
				return err
			}
			defer body.Close()
			var sent mesh.CandidatePageRequest
			if err := json.NewDecoder(body).Decode(&sent); err != nil {
				return err
			}
			if bitmap {
				if sent.ChunkCoverage == nil || !sent.ChunkCoverage.Valid() ||
					sent.ChunkCoverage.Size != chunkSize || len(sent.Regions) != 0 {
					return fmt.Errorf("large ChunkSet used a different selection on %s", req.URL.Path)
				}
				marked := 0
				for _, row := range sent.ChunkCoverage.Bits {
					marked += bits.OnesCount8(row)
				}
				if marked != len(coords) {
					return fmt.Errorf("wire bitmap marks %d Chunks, want %d", marked, len(coords))
				}
			} else if sent.ChunkCoverage != nil || len(sent.Regions) != len(coords) {
				return fmt.Errorf("small ChunkSet used a different selection on %s", req.URL.Path)
			}
			seen.Store(true)
			return nil
		},
	}
	runtime, err := profilemesh.New(c.config, []string{c.west}, &client)
	if err != nil {
		t.Fatal(err)
	}
	selected, err := interest.ChunkSet(chunkSize, coords...)
	if err != nil {
		t.Fatal(err)
	}
	alternate := slices.Clone(coords)
	slices.Reverse(alternate)
	sameSelection, err := interest.ChunkSet(chunkSize, append(alternate, eastChunk)...)
	if err != nil {
		t.Fatal(err)
	}
	spawn := func(endpoint string, node foundation.NodeID, position foundation.Vec2) foundation.EntityID {
		t.Helper()
		var created mesh.Authority
		if err := c.call(c.ctx, endpoint, "/v1/spawn", entity.Spec{Kind: "chunk-set-target", Position: position}, &created); err != nil {
			t.Fatal(err)
		}
		requireAuthority(t, created, created.Entity, node, 1)
		return created.Entity
	}
	westStart := foundation.Vec2{X: -16}
	westEnd := foundation.Vec2{X: math.Nextafter(-8, -16)}
	eastStart := foundation.Vec2{X: 16, Y: 8}
	want := map[foundation.EntityID]foundation.Vec2{
		spawn(c.west, "west", westStart): westStart,
		spawn(c.west, "west", westEnd):   westEnd,
		spawn(c.east, "east", eastStart): eastStart,
	}
	// These positions lie within the envelope of the selection but outside
	// the selected chunks. The first two test the open east and north edges.
	middlePoint := foundation.Vec2{X: -8}
	if !selected.Bounds().Contains(middlePoint) || selected.Contains(middlePoint) {
		t.Fatal("middle Worker must be inside the envelope and outside selected chunks")
	}
	spawn(middle, "middle", middlePoint)
	spawn(c.west, "west", foundation.Vec2{X: -12, Y: 8})
	spawn(c.east, "east", foundation.Vec2{X: 8, Y: 8})

	assertViews := func(label string, query func(context.Context) ([]entity.View, error)) {
		t.Helper()
		waitFor(t, c.ctx, label, func(ctx context.Context) error {
			views, err := query(ctx)
			if err != nil {
				return err
			}
			got := make(map[foundation.EntityID]foundation.Vec2, len(views))
			for _, view := range views {
				got[view.ID] = view.Position
			}
			if len(views) != len(want) || !maps.Equal(got, want) {
				return fmt.Errorf("got selected entities %v, want %v", views, want)
			}
			return nil
		})
	}
	query := func(ctx context.Context) ([]entity.View, error) {
		return runtime.Query(ctx, selected)
	}
	assertViews("nonadjacent chunks in two Workers", query)
	assertViews("snapshot respects nonadjacent chunk boundaries", func(ctx context.Context) ([]entity.View, error) {
		return runtime.QuerySnapshot(ctx, selected)
	})

	assertRefs := func(regions, refs int) {
		t.Helper()
		waitFor(t, c.ctx, "chunk set shares one remote retained region", func(ctx context.Context) error {
			gotRegions, err := replicaLeaseGauge(ctx, c.client, westOps, "dwe_world_retained_regions")
			if err != nil {
				return err
			}
			gotRefs, err := replicaLeaseGauge(ctx, c.client, westOps, "dwe_world_retained_observer_refs")
			if err != nil {
				return err
			}
			if gotRegions != regions || gotRefs != refs {
				return fmt.Errorf("west retained regions/refs %d/%d, want %d/%d", gotRegions, gotRefs, regions, refs)
			}
			return nil
		})
	}
	observe := func(observer *profile.Observer, region interest.Region) {
		t.Helper()
		assertViews("chunk set observation through west", func(ctx context.Context) ([]entity.View, error) {
			observer.Serial++
			views, err := runtime.QueryObserved(ctx, observer, region)
			if err == nil && observer.Route != c.west {
				return nil, fmt.Errorf("observer did not retain west ingress: %q", observer.Route)
			}
			return views, err
		})
	}
	first := &profile.Observer{ID: strings.Repeat("a", 32), Route: c.west}
	second := &profile.Observer{ID: strings.Repeat("b", 32), Route: c.west}
	observe(first, selected)
	observe(second, sameSelection)
	middleProcess.stop()
	newEast := foundation.Vec2{X: 17, Y: 9}
	want[spawn(c.east, "east", newEast)] = newEast
	assertViews("stateless query sees a new remote entity with middle offline", query)
	observe(second, sameSelection)
	assertRefs(1, 2)

	runtime.ReleaseObservation(c.ctx, first)
	assertRefs(1, 1)
	runtime.ReleaseObservation(c.ctx, second)
	assertRefs(0, 0)
	if !stateless.Load() || !retained.Load() {
		t.Fatal("did not exercise both stateless and retained selectors on the wire")
	}
}
