package distributed_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/studio"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestDurableMeshPreservesLargeCoordinatesAcrossHandoff(t *testing.T) {
	bounds := foundation.Bounds{Min: foundation.Vec2{X: 1e12, Y: -2e12}, Max: foundation.Vec2{X: 1e12 + 1e6, Y: -2e12 + 250000}}
	middle := bounds.Min.X + 500000
	cluster := startAuthorityCluster(t, func(config *mesh.Config) {
		config.Bounds = bounds
		config.Assignments[0].Bounds, config.Assignments[1].Bounds = bounds, bounds
		for i := range config.Assignments {
			cell := &config.Assignments[i]
			if cell.Node == "west" {
				cell.Bounds.Max.X = middle
			} else {
				cell.Bounds.Min.X = middle
			}
		}
		config.SpatialTileDepth = 4
	})
	ports := authorityAddresses(t, 2)
	cluster.westProcess.stop()
	cluster.eastProcess.stop()
	cluster.westProcess = cluster.startWorkerAtStore("large-west", "west", cluster.store,
		"-management-listen", ports[0], "-management-committed-tiles")
	cluster.eastProcess = cluster.startWorkerAtStore("large-east", "east", cluster.store, "-management-listen", ports[1])
	left, right := committedTileClient(t, cluster, ports[0]), committedTileClient(t, cluster, ports[1])
	observer, err := studio.NewCluster([]v1.Backend{left, right})
	if err != nil {
		t.Fatal(err)
	}
	y := bounds.Min.Y + 125001.25
	spawn := func(endpoint, name string, position foundation.Vec2) mesh.Authority {
		t.Helper()
		var result mesh.Authority
		if err := cluster.call(cluster.ctx, endpoint, "/v1/spawn", entity.Spec{Kind: name, Position: position}, &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	moved := spawn(cluster.west, "large coordinate landmark", foundation.Vec2{X: middle - .25, Y: y})
	east := spawn(cluster.east, "other landmark", foundation.Vec2{X: middle + 30.5, Y: y + 1})
	requireAuthority(t, moved, moved.Entity, "west", moved.Epoch)
	requireAuthority(t, east, east.Entity, "east", east.Epoch)
	pageQuery := v1.TileQuery{World: cluster.config.World, Space: cluster.config.Space, Level: 2, Width: 4, Height: 4, Committed: true}
	checkTiles := func(west, east uint64) {
		t.Helper()
		waitFor(t, cluster.ctx, "complete large-offset committed spatial counts", func(ctx context.Context) error {
			page, err := observer.SpatialTiles(ctx, pageQuery)
			if err != nil {
				return err
			}
			if page.WorldBounds != bounds || page.LogicalCount != 2 || page.Coverage != v1.TileCoverageComplete ||
				page.Tiles[2*4+1].LogicalCount != west || page.Tiles[2*4+2].LogicalCount != east {
				return fmt.Errorf("large signed-coordinate reference mismatch at revision %d: %+v", page.Revision, page.Tiles)
			}
			return nil
		})
	}
	checkTiles(1, 1)
	final := foundation.Vec2{X: middle + 1.125, Y: y}
	request := moveRequest("large-coordinate-handoff", moved.Entity, final.X)
	request.Command.Vector.Y = final.Y
	accepted := cluster.awaitCommand(cluster.west, request)
	requireAuthority(t, accepted, moved.Entity, "east", moved.Epoch+1)
	checkTiles(0, 2)
	window := foundation.Bounds{Min: foundation.Vec2{X: final.X - .125, Y: final.Y - .125}, Max: foundation.Vec2{X: final.X + .125, Y: final.Y + .125}}
	waitFor(t, cluster.ctx, "sub-unit exact distributed viewport and Inspector", func(ctx context.Context) error {
		page, err := observer.Snapshot(ctx, v1.Query{World: pageQuery.World, Space: pageQuery.Space, Bounds: window, Limit: 8})
		if err != nil {
			return err
		}
		detail, err := observer.Entity(ctx, pageQuery.World, pageQuery.Space, moved.Entity)
		if err != nil {
			return err
		}
		if len(page.Entities) != 1 || page.Entities[0].ID != moved.Entity || page.Entities[0].Position != final ||
			detail.Position != final || detail.Epoch != accepted.Epoch || detail.AuthorityWorker != "east" {
			return fmt.Errorf("large-coordinate viewport or Inspector mismatch: %+v / %+v", page.Entities, detail)
		}
		return nil
	})
	t.Logf("validated sparse 1000000×250000 bounds and exact (%0.3f,%0.3f) after a real cross-Worker handoff", final.X, final.Y)
	if os.Getenv("WF_STUDIO_LARGE_MESH_E2E") != "1" {
		return
	}
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	address := authorityAddresses(t, 1)[0]
	origin := "http://" + address
	startService(t, cluster.work, "studio-large-mesh", filepath.Join(root, "web/studio/.build/studiod"),
		"-listen", address, "-runtime", "http://"+ports[0], "-runtime", "http://"+ports[1],
		"-assets", filepath.Join(root, "web/studio/dist"))
	waitForStudioCapabilities(t, cluster.ctx, cluster.client, origin)
	output := filepath.Join(cluster.work, "large-coordinate-browser")
	if artifactRoot := os.Getenv("WF_STUDIO_LARGE_MESH_ARTIFACTS"); artifactRoot != "" {
		output = filepath.Join(artifactRoot, filepath.Base(filepath.Dir(cluster.work)), filepath.Base(cluster.work))
	}
	browser := exec.CommandContext(cluster.ctx, "npm", "--prefix", "web/studio", "run", "e2e", "--", "--workers=1", "--output="+output)
	browser.Dir = root
	browser.Env = append(os.Environ(), "WF_STUDIO_LARGE_MESH_ORIGIN="+origin,
		"WF_STUDIO_LARGE_MESH_ENTITY="+strconv.FormatUint(uint64(moved.Entity), 10))
	if data, err := browser.CombinedOutput(); err != nil {
		t.Fatalf("large-coordinate real-browser verification: %v %s", err, data)
	} else {
		t.Logf("large-coordinate Chromium: %s", data)
	}
}
