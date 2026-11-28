package distributed_test

import (
	"context"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeStickyGeometryStandbyKeepCurrentBoundariesAcrossRestart(t *testing.T) {
	testNativeStickyGeometryStandby(t, false)
}

func TestNativeStickyResizeStandbyKeepsAddedCellAcrossTakeover(t *testing.T) {
	testNativeStickyGeometryStandby(t, true)
}

func testNativeStickyGeometryStandby(t *testing.T, resize bool) {
	t.Helper()
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		configureLeaseFailover(config)
		config.DurableStickyOwnership, config.DurableStickyGeometry = true, true
		config.DurableStickyResize = resize
		config.ScopedWorkIndex, config.RevisionedWorkIndex = true, true
		config.AdminToken = "sticky-combined-native-admin"
	})
	_, store := failoverStore(t, c.config, []string{c.store})
	address := authorityAddresses(t, 1)[0]
	endpoint := "http://" + address
	startSpare := func(name string) *serviceProcess {
		t.Helper()
		worker := startService(t, c.work, name, c.world, "-mesh", c.configPath, "-node", "spare-west",
			"-listen", address, "-advertise", endpoint, "-directory", c.directory, "-store", c.store)
		waitHealthy(t, c.ctx, name, c.client, endpoint, worker)
		return worker
	}
	spare := startSpare("combined-sticky-spare")
	row := c.spawn(c.west, "seam-anchor", -8)
	before := failoverRecord(t, c.ctx, store, row.Entity)
	edit := func(id string, topology mesh.Topology, seam float64) mesh.Topology {
		t.Helper()
		plan := mesh.TopologyPlan{ID: id, ExpectedVersion: topology.Version, Assignments: slices.Clone(topology.Assignments)}
		for i, a := range plan.Assignments {
			if a.Cell == "west" {
				plan.Assignments[i].Bounds.Max.X = seam
			} else {
				plan.Assignments[i].Bounds.Min.X = seam
			}
		}
		result := c.applyPlan(c.east, plan)
		if result.Version != topology.Version+1 || result.EffectiveGeometryVersion() != topology.EffectiveGeometryVersion()+1 ||
			!reflect.DeepEqual(result.Assignments, plan.Assignments) {
			t.Fatalf("edit changed authority, or missed expected new bounds: %+v", result)
		}
		return result
	}
	first := edit("first-edit", c.topology(c.east), -10)
	spatialAfterEdit := foundation.CellID("east")
	if resize {
		admission := mesh.NodeAddRequest{Node: "east-north-node", Cell: "east-north"}
		if err := mesh.Call(c.ctx, c.client, c.east, mesh.NodeAddPath, c.config.AdminToken, admission, nil); err != nil {
			t.Fatalf("admit split worker: %v", err)
		}
		addr := authorityAddresses(t, 1)[0]
		childEndpoint := "http://" + addr
		child := startService(t, c.work, "combined-sticky-split-child", c.world, "-mesh", c.configPath,
			"-node", string(admission.Node), "-listen", addr, "-advertise", childEndpoint, "-directory", c.directory, "-store", c.store)
		waitHealthy(t, c.ctx, "combined-sticky-split-child", c.client, childEndpoint, child)
		plan := mesh.TopologyPlan{ID: "split-east-before-standby", ExpectedVersion: first.Version, Assignments: slices.Clone(first.Assignments)}
		for i, entry := range plan.Assignments {
			if entry.Cell == "east" {
				plan.Assignments[i].Bounds.Max.Y = 0
				entry.Node, entry.Cell, entry.Bounds.Min.Y = admission.Node, admission.Cell, 0
				plan.Assignments = append(plan.Assignments, entry)
				break
			}
		}
		first = c.applyPlan(c.east, plan)
		if len(first.Assignments) != len(c.config.Assignments)+1 {
			t.Fatalf("split did not reach the published standby layout: %+v", first)
		}
		spatialAfterEdit = admission.Cell
	}
	canonical, placement, err := store.GetActivePlacement(c.ctx, row.Entity)
	if err != nil || placement.Cell != spatialAfterEdit || !reflect.DeepEqual(canonical, before) {
		t.Fatalf("initial edit rewrote anchored state: %+v %+v %v", canonical, placement, err)
	}
	c.westProcess.stop()
	var promoted authority.Record
	waitFor(t, c.ctx, "standby lease promotion under edited geometry", func(ctx context.Context) error {
		row, current, err := store.GetActivePlacement(ctx, row.Entity)
		if err != nil {
			return err
		}
		if row.Authority.Node != "spare-west" || row.Authority.Epoch != before.Authority.Epoch+1 || row.Fencing == before.Fencing ||
			current.Cell != spatialAfterEdit || current.GeometryVersion != first.EffectiveGeometryVersion() {
			return fmt.Errorf("waiting for observed standby and unchanged placement: %+v %+v", row.Authority, current)
		}
		promoted = row
		return nil
	})
	published := c.topology(c.east)
	if published.Version != first.Version+1 || published.EffectiveGeometryVersion() != first.EffectiveGeometryVersion() {
		t.Fatalf("standby changed the geometry generation: %+v", published)
	}
	for i, a := range published.Assignments {
		if a.Cell != first.Assignments[i].Cell || a.Bounds != first.Assignments[i].Bounds {
			t.Fatalf("standby restored the initial bounds: %+v", published)
		}
	}
	c.awaitView(c.east, authorityRegion(-8), row.Entity, -8, "", "")

	spare.stop()
	startSpare("combined-sticky-spare-restarted")
	var restarted authority.Record
	waitFor(t, c.ctx, "active standby reopened mode and recovered its scope", func(ctx context.Context) error {
		current, err := store.GetActive(ctx, row.Entity)
		if err != nil {
			return err
		}
		if current.Authority.Node != promoted.Authority.Node || current.Authority.Incarnation == promoted.Authority.Incarnation ||
			current.Authority.Epoch != promoted.Authority.Epoch+1 || current.Fencing == promoted.Fencing {
			return fmt.Errorf("waiting for the new standby incarnation: %+v", current.Authority)
		}
		restarted = current
		return nil
	})
	final := edit("edit-after-standby-restart", published, -5)
	current, spatial, err := store.GetActivePlacement(c.ctx, row.Entity)
	if err != nil || !reflect.DeepEqual(current, restarted) || spatial.Cell != "west" ||
		spatial.GeometryVersion != final.EffectiveGeometryVersion() {
		t.Fatalf("edit after restart did not preserve active authority: %+v %+v %v", current, spatial, err)
	}
	request := mesh.RoutedCommandV2{Authority: promoted.Authority, Fencing: promoted.Fencing,
		Request: haCommand(row.Entity, "pre-restart-stale", "forbidden", "old")}
	if err := mesh.Call(c.ctx, c.client, endpoint, "/internal/v2/command", c.config.Secret, request, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("old standby incarnation retained write access: %v", err)
	}
	view := c.awaitView(c.east, authorityRegion(-8), row.Entity, -8, "", "")
	if view.Components["forbidden"] != nil || view.Position != (foundation.Vec2{X: -8}) {
		t.Fatalf("cross-Cell AOI revealed incorrect authoritative state: %+v", view)
	}
	created := c.spawn(endpoint, "new-west", -8)
	if created.Node != current.Authority.Node || created.Cell != current.Authority.Cell {
		t.Fatalf("current boundary did not route new spawn to surviving authority: %+v", created)
	}
}
