package distributed_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/balance"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func TestMeasuredRebalanceStagesOverAtomicLimit(t *testing.T) {
	const cohortSize, eventsPerAnchor = 72, 2
	const westX, middleX, eastX = -24., -8., 8.
	policy := balance.Policy{
		MinSize: 4, MaxCells: 3, High: 3, Low: 0, Hysteresis: 0.25,
		Weights: balance.Weights{Events: 1},
	}
	c := startGeometryCluster(t, func(config *mesh.Config) {
		config.BalancePolicy = &policy
	})
	namespace := authority.Namespace(c.config.World, c.config.Space)
	receiptPrefix := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(namespace)) + "/topology-changes/"
	gate := startMatchingEtcdPutGate(t, c.store, func(key string) bool {
		return strings.HasPrefix(key, receiptPrefix)
	}, 0, false)
	startGatedGeometryPrimaries(c, gate.endpoint)
	middle := "http://" + authorityAddresses(t, 1)[0]
	startGeometryWorker(c, "measured-rebalance-middle", "middle", middle, gate.endpoint)
	store := geometryAuthorityStore(c)
	initial := c.topology(c.east)

	positions := make(map[foundation.EntityID]float64, 2*cohortSize+1)
	var anchors []foundation.EntityID
	// Keep each cohort contiguous in the durable index so the sampled
	// histogram contains both locations even when the worker subsamples.
	for _, x := range []float64{westX, middleX} {
		for i := range cohortSize {
			created := c.spawn(c.west, fmt.Sprintf("rebalance-%g-%d", x, i), x)
			positions[created.Entity] = x
			if i == 0 {
				anchors = append(anchors, created.Entity)
			}
		}
	}
	east := c.spawn(c.east, "rebalance-unaffected", eastX)
	positions[east.Entity] = eastX
	if len(positions) != 2*cohortSize+1 {
		t.Fatalf("invalid test population: %d distinct entity IDs", len(positions))
	}

	awaitMeasuredPressure := func(pending int) {
		t.Helper()
		waitFor(t, c.ctx, fmt.Sprintf("worker tick samples %d pending events", pending), func(ctx context.Context) error {
			var report struct {
				Cell         foundation.CellID
				TickDuration time.Duration
				Entities     struct {
					Real      int
					Pending   int
					Histogram []balance.Sample
				}
			}
			var payload json.RawMessage
			if err := mesh.Call(ctx, c.client, c.west, "/internal/v3/load", c.config.Secret, mesh.Empty{}, &payload); err != nil {
				return err
			}
			if err := json.Unmarshal(payload, &report); err != nil {
				return err
			}
			if report.Cell != "west" || report.TickDuration <= 0 || report.Entities.Real != 2*cohortSize ||
				report.Entities.Pending != pending {
				return fmt.Errorf("wrong worker sample: cell=%s tick=%s real=%d pending=%d", report.Cell,
					report.TickDuration, report.Entities.Real, report.Entities.Pending)
			}
			for _, x := range []float64{westX, middleX} {
				found := slices.ContainsFunc(report.Entities.Histogram, func(sample balance.Sample) bool {
					return sample.Position.X == x && sample.Cost > 0
				})
				if !found {
					return fmt.Errorf("worker histogram does not sample x=%g", x)
				}
			}
			return nil
		})
	}

	const rebalancePath = "/v3/rebalance"
	awaitMeasuredPressure(0)
	var noChange mesh.Topology
	err := c.adminCall(c.ctx, c.east, rebalancePath, mesh.Empty{}, &noChange)
	if err != nil || !reflect.DeepEqual(noChange, initial) {
		t.Fatalf("entity population alone triggered rebalance: %+v, %v", noChange, err)
	}
	for _, id := range anchors {
		for i := range eventsPerAnchor {
			timer := mesh.TimerRequest{
				ID:      fmt.Sprintf("measured-rebalance-event-%d", i),
				At:      time.Now().UTC().Add(time.Hour),
				Command: haCommand(id, "", "rebalance-arrival", "reached").Command,
			}
			if err := c.call(c.ctx, c.west, "/v2/timer", timer, nil); err != nil {
				t.Fatal(err)
			}
		}
	}
	awaitMeasuredPressure(len(anchors) * eventsPerAnchor)
	before := readGeometryRecords(t, c.ctx, store, len(positions))
	for _, id := range anchors {
		if len(before[id].Timers) != eventsPerAnchor {
			t.Fatalf("pending events were not persisted for entity %d", id)
		}
	}

	gate.armed.Store(true)
	ctx, cancel := context.WithTimeout(c.ctx, 12*time.Second)
	defer cancel()
	admin := &http.Client{Transport: c.client.Transport, CheckRedirect: c.client.CheckRedirect}
	result := make(chan geometryApplyResult, 1)
	go func() {
		var value mesh.Topology
		err := mesh.Call(ctx, admin, c.east, rebalancePath, c.config.AdminToken, mesh.Empty{}, &value)
		result <- geometryApplyResult{value, err}
	}()
	select {
	case <-gate.reached:
	case response := <-result:
		t.Fatalf("rebalance finished before the publication CAS: %+v, %v", response.value, response.err)
	case <-ctx.Done():
		t.Fatalf("rebalance did not reach publication: %v", ctx.Err())
	}
	progress, err := store.TopologyProgress(ctx)
	if err != nil || progress.ID == "" || progress.ExpectedVersion != initial.Version ||
		progress.Phase != "staging" || progress.Processed != cohortSize {
		t.Fatalf("rebalance did not stage the expected placements: %+v, %v", progress, err)
	}
	if old := c.topology(c.east); !reflect.DeepEqual(old, initial) {
		t.Fatalf("rebalance published before its final CAS: %+v", old)
	}
	gate.allow()
	response := <-result
	if response.err != nil {
		t.Fatalf("rebalance could not publish: %v", response.err)
	}
	requireGeometryPublication(t, response.value, initial, progress.ID, 3)
	after := readGeometryRecords(t, ctx, store, len(positions))
	requireGeometryRelocation(t, before, after, positions, middleX, "middle", "middle")
	for _, endpoint := range []string{c.west, c.east, middle} {
		c.awaitTopologyViews(endpoint, positions)
	}
}
