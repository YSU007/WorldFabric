package distributed_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeCellSetAOIExcludesUnselectedWorkerAndTracksHandoff(t *testing.T) {
	const westBoundary, eastBoundary = -8., 8.
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.Assignments[0].Bounds.Max.X = westBoundary
		config.Assignments[1].Bounds.Min.X = eastBoundary
		config.Assignments = append(config.Assignments, mesh.Assignment{
			Cell: "middle", Node: "middle",
			Bounds: foundation.Bounds{
				Min: foundation.Vec2{X: westBoundary, Y: config.Bounds.Min.Y},
				Max: foundation.Vec2{X: eastBoundary, Y: config.Bounds.Max.Y},
			},
		})
	})
	addrs := authorityAddresses(t, 2)
	middle := "http://" + addrs[0]
	middleProcess := startGeometryWorker(c, "middle-cell-set", "middle", middle, c.store)
	c.westProcess.stop()
	c.westProcess = c.startWorkerAtStore("west-cell-set", "west", c.store, "-ops-listen", addrs[1])
	ops := "http://" + addrs[1] + "/metrics"

	runtime, err := profilemesh.New(c.config, []string{c.west, middle, c.east}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	layout, err := c.config.Layout()
	if err != nil {
		t.Fatal(err)
	}
	selected, err := interest.CellSet(layout, "east", "west")
	if err != nil {
		t.Fatal(err)
	}
	omitted, err := interest.CellSet(layout, "middle")
	if err != nil {
		t.Fatal(err)
	}

	traveler := c.spawn(c.west, "cell-set-target", -16)
	center := c.spawn(middle, "cell-set-target", 0)
	edge := c.spawn(c.east, "cell-set-target", eastBoundary)
	requireAuthority(t, traveler, traveler.Entity, "west", 1)
	requireAuthority(t, center, center.Entity, "middle", 1)
	requireAuthority(t, edge, edge.Entity, "east", 1)
	assertViews := func(label string, query func(context.Context) ([]entity.View, error), want map[foundation.EntityID]float64) {
		t.Helper()
		waitFor(t, c.ctx, label, func(ctx context.Context) error {
			views, err := query(ctx)
			if err != nil {
				return err
			}
			seen := make(map[foundation.EntityID]bool, len(views))
			for _, view := range views {
				x, expected := want[view.ID]
				if !expected || seen[view.ID] || view.Position != (foundation.Vec2{X: x}) {
					return fmt.Errorf("unexpected, stale or duplicate entity in %v", views)
				}
				seen[view.ID] = true
			}
			if len(seen) != len(want) {
				return fmt.Errorf("got %v, want entity positions %v", views, want)
			}
			return nil
		})
	}
	assertRefs := func(regions, refs int) {
		t.Helper()
		waitFor(t, c.ctx, "west shared remote cursors and observer references", func(ctx context.Context) error {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, ops, nil)
			if err != nil {
				return err
			}
			response, err := c.client.Do(req)
			if err != nil {
				return err
			}
			defer response.Body.Close()
			body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
			if err != nil {
				return err
			}
			if response.StatusCode != http.StatusOK ||
				!strings.Contains(string(body), fmt.Sprintf("\ndwe_world_retained_regions %d\n", regions)) ||
				!strings.Contains(string(body), fmt.Sprintf("\ndwe_world_retained_observer_refs %d\n", refs)) {
				return fmt.Errorf("expected retained regions/observer references %d/%d; metrics HTTP status %d",
					regions, refs, response.StatusCode)
			}
			return nil
		})
	}

	full := map[foundation.EntityID]float64{traveler.Entity: -16, edge.Entity: eastBoundary}
	assertViews("selected Cell query spans both active suppliers", func(ctx context.Context) ([]entity.View, error) {
		return runtime.Query(ctx, selected)
	}, full)
	assertViews("unselected Cell has a live entity", func(ctx context.Context) ([]entity.View, error) {
		return runtime.Query(ctx, omitted)
	}, map[foundation.EntityID]float64{center.Entity: 0})
	assertViews("selected complete snapshot", func(ctx context.Context) ([]entity.View, error) {
		return runtime.QuerySnapshot(ctx, selected)
	}, full)

	observers := []*profile.Observer{
		{ID: strings.Repeat("a", 32), Route: c.west},
		{ID: strings.Repeat("b", 32), Route: c.west},
	}
	for _, observer := range observers {
		t.Cleanup(func() { runtime.ReleaseObservation(c.ctx, observer) })
	}
	observe := func(observer *profile.Observer, want map[foundation.EntityID]float64) {
		t.Helper()
		assertViews("retained Cell set", func(ctx context.Context) ([]entity.View, error) {
			observer.Serial++
			views, err := runtime.QueryObserved(ctx, observer, selected)
			if err == nil && observer.Route != c.west {
				return nil, fmt.Errorf("observer failed to retain west ingress: %q", observer.Route)
			}
			return views, err
		}, want)
	}
	for _, observer := range observers {
		observe(observer, full)
	}
	assertRefs(1, 2)

	excluded := c.awaitCommand(c.west, moveRequest("cell-set-west-to-middle", traveler.Entity, westBoundary))
	requireAuthority(t, excluded, traveler.Entity, "middle", traveler.Epoch+1)
	observe(observers[0], map[foundation.EntityID]float64{edge.Entity: eastBoundary})
	assertViews("the omitted half-open boundary belongs to middle", func(ctx context.Context) ([]entity.View, error) {
		return runtime.Query(ctx, omitted)
	}, map[foundation.EntityID]float64{center.Entity: 0, traveler.Entity: westBoundary})

	included := c.awaitCommand(middle, moveRequest("cell-set-middle-to-east", traveler.Entity, eastBoundary+4))
	requireAuthority(t, included, traveler.Entity, "east", excluded.Epoch+1)
	arrived := map[foundation.EntityID]float64{edge.Entity: eastBoundary, traveler.Entity: eastBoundary + 4}
	observe(observers[0], arrived)
	assertRefs(1, 2)

	middleProcess.stop()
	assertViews("selected Cell query with the unselected Worker offline", func(ctx context.Context) ([]entity.View, error) {
		return runtime.Query(ctx, selected)
	}, arrived)
	observe(observers[1], arrived)
	assertRefs(1, 2)

	runtime.ReleaseObservation(c.ctx, observers[0])
	assertRefs(1, 1)
	runtime.ReleaseObservation(c.ctx, observers[1])
	assertRefs(0, 0)
}
