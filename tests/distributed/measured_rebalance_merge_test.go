package distributed_test

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/balance"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func TestMeasuredRebalanceMergesAfterPendingWorkSettles(t *testing.T) {
	const rebalancePath = "/v3/rebalance"
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.AdminToken = "test-measured-merge-admin"
		config.BalancePolicy = &balance.Policy{
			MinSize: 4, MaxCells: 2, High: 4, Low: 0.5, Hysteresis: 0.2,
			Weights: balance.Weights{Events: 1, Migration: 40},
		}
	})
	store := geometryAuthorityStore(c)
	initial := c.topology(c.east)
	positions := make(map[foundation.EntityID]float64)
	for i, x := range []float64{-24, -16, -8} {
		row := c.spawn(c.west, fmt.Sprintf("kept-%d", i), x)
		positions[row.Entity] = x
	}
	moving := c.spawn(c.east, "merge-target", 8)
	positions[moving.Entity] = 8
	original := haCommand(moving.Entity, "merge-prior-effect", "status", "before arrival")
	c.awaitCommand(c.west, original)
	pending := mesh.TimerRequest{
		ID: "merge-arrival", At: time.Now().UTC().Add(5 * time.Second),
		Command: haCommand(moving.Entity, "", "arrival", "arrived").Command,
	}
	if err := c.call(c.ctx, c.east, "/v2/timer", pending, nil); err != nil {
		t.Fatal(err)
	}

	awaitLoad := func(endpoint string, cell foundation.CellID, real, count int) {
		t.Helper()
		waitFor(t, c.ctx, fmt.Sprintf("measured load for %s with %d reals and %d timers", cell, real, count), func(ctx context.Context) error {
			var sample struct {
				Cell         foundation.CellID
				TickDuration time.Duration
				Entities     struct{ Real, Pending int }
			}
			var response json.RawMessage
			if err := mesh.Call(ctx, c.client, endpoint, "/internal/v3/load", c.config.Secret, mesh.Empty{}, &response); err != nil {
				return err
			}
			if err := json.Unmarshal(response, &sample); err != nil {
				return err
			}
			if sample.Cell != cell || sample.TickDuration <= 0 || sample.Entities.Real != real || sample.Entities.Pending != count {
				return fmt.Errorf("load has not settled: %+v", sample)
			}
			return nil
		})
	}
	awaitLoad(c.west, "west", 3, 0)
	awaitLoad(c.east, "east", 1, 1)
	// Use the event deadline to ensure the control is evaluated while the
	// worker still owns pending work at the original population.
	blocked, cancel := context.WithDeadline(c.ctx, pending.At)
	var unchanged mesh.Topology
	err := c.adminCall(blocked, c.east, rebalancePath, mesh.Empty{}, &unchanged)
	cancel()
	if err != nil || !reflect.DeepEqual(unchanged, initial) {
		t.Fatalf("pending east work should prevent a merge: %+v, %v", unchanged, err)
	}

	waitFor(t, c.ctx, "persistent event applies before merge", func(ctx context.Context) error {
		row, err := store.Get(ctx, moving.Entity)
		if err != nil {
			return err
		}
		if len(row.Timers) != 0 || string(row.State.Components["arrival"].Data) != "arrived" {
			return fmt.Errorf("arrival has not committed")
		}
		return nil
	})
	awaitLoad(c.east, "east", 1, 0)
	before := readGeometryRecords(t, c.ctx, store, len(positions))

	var merged mesh.Topology
	if err := c.adminCall(c.ctx, c.east, rebalancePath, mesh.Empty{}, &merged); err != nil {
		t.Fatal(err)
	}
	if merged.ChangeID == "" {
		t.Fatal("the cost-based merge did not publish a change ID")
	}
	requireGeometryPublication(t, merged, initial, merged.ChangeID, 1)
	remaining := merged.Assignments[0]
	if remaining.Cell != "west" || remaining.Node != "west" || remaining.Bounds != c.config.Bounds {
		t.Fatalf("merge failed to preserve the lower-migration-cost arrangement: %+v", merged)
	}
	after := readGeometryRecords(t, c.ctx, store, len(positions))
	requireGeometryRelocation(t, before, after, positions, 8, "west", "west")
	if !reflect.DeepEqual(before[moving.Entity].State, after[moving.Entity].State) {
		t.Fatal("merged entity lost the state produced by the expired timer")
	}
	requireGeometryStaleWriter(t, c, c.east, before[moving.Entity], "pre-merge-epoch")

	c.awaitCommand(c.west, original)
	final, err := store.Get(c.ctx, moving.Entity)
	if err != nil || final.Revision != after[moving.Entity].Revision {
		t.Fatalf("replaying a pre-merge command changed the durable row: %+v, %v", final, err)
	}
	var deliveries int
	_, err = store.ReplayJournal(c.ctx, 0, func(entry authority.JournalEntry) error {
		if entry.Entity == moving.Entity && entry.Outcome == authority.Applied && entry.Effect != nil && entry.Effect.Key == "arrival" {
			deliveries++
		}
		return nil
	})
	if err != nil || deliveries != 1 {
		t.Fatalf("expected exactly one arrival settlement across the merge, entries=%d err=%v", deliveries, err)
	}
	var successive mesh.Topology
	err = c.adminCall(c.ctx, c.west, rebalancePath, mesh.Empty{}, &successive)
	if err != nil || !reflect.DeepEqual(successive, merged) {
		t.Fatalf("settled merged topology changed during a repeated policy check: %+v, %v", successive, err)
	}
	c.awaitTopologyViews(c.west, positions)
}
