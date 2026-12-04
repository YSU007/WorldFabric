package distributed_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/balance"
	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

func TestLiveTopologySplitDrainMerge(t *testing.T) {
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.AdminToken = "tests-distinct-admin"
		config.Standby = []mesh.Standby{{Node: "middle", Cell: "middle"}, {Node: "west-next", Cell: "west"}}
	})
	middle := c.startStandby("middle")
	replacement := c.startStandby("west-next")
	spawnWest := c.spawn(c.west, "west-unit", -12)
	spawnMiddle := c.spawn(c.west, "middle-unit", -4)

	initial := c.topology(c.east)
	if initial.Version != 1 {
		t.Fatalf("initial topology = %+v", initial)
	}
	split := mesh.TopologyPlan{ID: "live-split", ExpectedVersion: initial.Version, Assignments: slices.Clone(initial.Assignments)}
	for i, cell := range split.Assignments {
		if cell.Cell != "west" {
			continue
		}
		newCell := cell
		newCell.Cell, newCell.Node, newCell.Bounds.Min.X = "middle", "middle", -8
		split.Assignments[i].Bounds.Max.X = -8
		split.Assignments = append(split.Assignments, newCell)
		break
	}
	if err := c.call(c.ctx, c.east, "/v3/topology", split, nil); !httpStatus(err, http.StatusUnauthorized) {
		t.Fatalf("client token accepted for topology update: %v", err)
	}
	splitResult := c.applyPlan(c.east, split)
	if splitResult.Version != initial.Version+1 || len(splitResult.Assignments) != 3 {
		t.Fatalf("split topology = %+v", splitResult)
	}
	// A previously connected entry node uses the new geometry immediately.
	c.awaitTopologyViews(c.west, map[foundation.EntityID]float64{spawnWest.Entity: -12, spawnMiddle.Entity: -4})
	moved := c.awaitCommand(c.east, moveRequest("new-middle-owner", spawnMiddle.Entity, -4))
	requireAuthority(t, moved, spawnMiddle.Entity, "middle", spawnMiddle.Epoch+1)
	unchanged := c.awaitCommand(middle, moveRequest("original-west-owner", spawnWest.Entity, -12))
	requireAuthority(t, unchanged, spawnWest.Entity, "west", spawnWest.Epoch)

	reassign := mesh.TopologyPlan{ID: "drain-west", ExpectedVersion: splitResult.Version, Assignments: slices.Clone(splitResult.Assignments)}
	for i, cell := range reassign.Assignments {
		if cell.Cell == "west" {
			reassign.Assignments[i].Node = "west-next"
		}
	}
	swapped := c.applyPlan(c.east, reassign)
	westOwner := c.awaitCommand(c.west, moveRequest("new-west-owner", spawnWest.Entity, -12))
	requireAuthority(t, westOwner, spawnWest.Entity, "west-next", spawnWest.Epoch+1)
	// Old west is no longer an active simulation owner.
	c.westProcess.stop()
	c.awaitTopologyViews(replacement, map[foundation.EntityID]float64{spawnWest.Entity: -12, spawnMiddle.Entity: -4})

	merge := mesh.TopologyPlan{ID: "live-merge", ExpectedVersion: swapped.Version}
	for _, cell := range swapped.Assignments {
		if cell.Cell == "middle" {
			continue
		}
		if cell.Cell == "west" {
			cell.Bounds.Max.X = 0
		}
		merge.Assignments = append(merge.Assignments, cell)
	}
	merged := c.applyPlan(c.east, merge)
	if merged.Version != swapped.Version+1 || len(merged.Assignments) != 2 {
		t.Fatalf("merged topology = %+v", merged)
	}
	end := c.awaitCommand(middle, moveRequest("merged-owner", spawnMiddle.Entity, -4))
	requireAuthority(t, end, spawnMiddle.Entity, "west-next", moved.Epoch+1)
	c.awaitTopologyViews(c.east, map[foundation.EntityID]float64{spawnWest.Entity: -12, spawnMiddle.Entity: -4})
	replayed := c.applyPlan(c.east, split)
	if replayed.Version != splitResult.Version || c.topology(c.east).Version != merged.Version {
		t.Fatalf("topology receipt replay = %+v", replayed)
	}
	merge.ID = "stale"
	if err := c.adminCall(c.ctx, c.east, "/v3/topology", merge, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("stale layout accepted: %v", err)
	}
}

func TestMeasuredRebalancePromotesStandby(t *testing.T) {
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.AdminToken = "tests-distinct-admin"
		config.Standby = []mesh.Standby{{Node: "middle", Cell: "middle"}}
		config.BalanceLeader = "west"
		config.BalanceInterval = 150 * time.Millisecond
		config.BalancePolicy = &balance.Policy{
			MinSize: 4, MaxCells: 3, High: 0.001, Low: 0,
			Weights: balance.Weights{TickMS: 500},
		}
	})
	left := c.spawn(c.west, "left", -22)
	right := c.spawn(c.west, "right", -5)
	_ = c.startStandby("middle")
	waitFor(t, c.ctx, "measured automatic split", func(ctx context.Context) error {
		current, err := c.readTopology(ctx, c.east)
		if err != nil {
			return err
		}
		if current.Version == 1 || len(current.Assignments) != 3 {
			return fmt.Errorf("expected split, got %d assignments at version %d", len(current.Assignments), current.Version)
		}
		for _, assigned := range current.Assignments {
			if assigned.Node == "middle" && assigned.Cell == "middle" {
				return nil
			}
		}
		return fmt.Errorf("standby not activated")
	})
	c.awaitTopologyViews(c.west, map[foundation.EntityID]float64{left.Entity: -22, right.Entity: -5})
	c.awaitTopologyViews(c.east, map[foundation.EntityID]float64{left.Entity: -22, right.Entity: -5})
}

func (c *authorityCluster) startStandby(id foundation.NodeID, extra ...string) string {
	c.t.Helper()
	address := authorityAddresses(c.t, 1)[0]
	endpoint := "http://" + address
	args := []string{"-mesh", c.configPath, "-node", string(id),
		"-listen", address, "-advertise", endpoint, "-directory", c.directory, "-store", c.store}
	process := startService(c.t, c.work, string(id), c.world, append(args, extra...)...)
	waitHealthy(c.t, c.ctx, string(id), c.client, endpoint, process)
	return endpoint
}

func (c *authorityCluster) topology(endpoint string) mesh.Topology {
	c.t.Helper()
	value, err := c.readTopology(c.ctx, endpoint)
	if err != nil {
		c.t.Fatal(err)
	}
	return value
}

func (c *authorityCluster) readTopology(ctx context.Context, endpoint string) (mesh.Topology, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/v3/topology", nil)
	if err != nil {
		return mesh.Topology{}, err
	}
	request.Header.Set("Authorization", "Bearer "+c.config.AdminToken)
	response, err := c.client.Do(request)
	if err != nil {
		return mesh.Topology{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return mesh.Topology{}, fmt.Errorf("topology HTTP status %d", response.StatusCode)
	}
	var result mesh.Topology
	err = json.NewDecoder(response.Body).Decode(&result)
	return result, err
}

func (c *authorityCluster) adminCall(ctx context.Context, endpoint, path string, request, response any) error {
	return mesh.Call(ctx, c.client, endpoint, path, c.config.AdminToken, request, response)
}

func (c *authorityCluster) applyPlan(endpoint string, plan mesh.TopologyPlan) mesh.Topology {
	c.t.Helper()
	var result mesh.Topology
	if err := c.adminCall(c.ctx, endpoint, "/v3/topology", plan, &result); err != nil {
		c.t.Fatal(err)
	}
	return result
}

func (c *authorityCluster) awaitTopologyViews(endpoint string, expected map[foundation.EntityID]float64) {
	c.t.Helper()
	waitFor(c.t, c.ctx, "complete non-duplicated topology projection", func(ctx context.Context) error {
		var views []entity.View
		if err := c.call(ctx, endpoint, "/v1/query", c.config.Bounds, &views); err != nil {
			return err
		}
		if len(views) != len(expected) {
			return fmt.Errorf("received %d views, expected %d", len(views), len(expected))
		}
		seen := make(map[foundation.EntityID]bool, len(views))
		for _, view := range views {
			x, exists := expected[view.ID]
			if !exists || seen[view.ID] || view.Position != (foundation.Vec2{X: x}) {
				return fmt.Errorf("unexpected topology projection %+v", view)
			}
			seen[view.ID] = true
		}
		return nil
	})
}
