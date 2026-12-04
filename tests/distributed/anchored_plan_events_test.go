package distributed_test

import (
	"fmt"
	"net/http"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/simulation"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeAnchoredPlanEmitsDurableTimerLifecycle(t *testing.T) {
	cluster := startAuthorityCluster(t, func(config *mesh.Config) {
		config.SimulationMode = simulation.EventDriven
		config.EventAnchoredPlans = true
	})
	addresses := authorityAddresses(t, 2)
	cluster.westProcess.stop()
	cluster.westProcess = cluster.startWorkerAtStore("west-anchored-native-events", "west", cluster.store,
		"-management-listen", addresses[0], "-management-traces", "-ops-listen", addresses[1])
	client, err := v1.NewClient("http://"+addresses[0], cluster.client)
	if err != nil {
		t.Fatal(err)
	}
	clusterID := cluster.spawn(cluster.west, "native-anchored-timer", -8).Entity
	plan := simulation.Plan{ID: "native-event-anchored-create", Group: "anchored-events",
		Command: haCommand(clusterID, "", "plan-proof", "created").Command,
		Timers: []simulation.TimedCommand{{At: time.Now().UTC().Add(time.Hour),
			Command: haCommand(clusterID, "", "plan-proof", "fired").Command}}}
	if err := cluster.call(cluster.ctx, cluster.west, "/v3/plan", plan, nil); err != nil {
		t.Fatal(err)
	}
	store := geometryAuthorityStore(cluster)
	reserved := failoverRecord(t, cluster.ctx, store, clusterID)
	if len(reserved.Timers) != 1 || reserved.Timers[0].Group != plan.Group ||
		!reserved.Timers[0].At.Equal(plan.Timers[0].At) {
		t.Fatalf("anchored plan's committed timer differs from its input: %+v", reserved.Timers)
	}
	if err := cluster.call(cluster.ctx, cluster.west, "/v3/plan", plan, nil); err != nil {
		t.Fatalf("exact anchored plan failed to replay: %v", err)
	}
	changed := plan
	changed.Command = haCommand(clusterID, "", "plan-proof", "changed on replay").Command
	if err := cluster.call(cluster.ctx, cluster.west, "/v3/plan", changed, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("anchored plan with the same ID and a different payload was accepted: %v", err)
	}
	if row := failoverRecord(t, cluster.ctx, store, clusterID); row.Revision != reserved.Revision {
		t.Fatalf("duplicate or changed plan wrote the stored record: %+v", row)
	}
	query := v1.EventQuery{World: cluster.config.World, Space: cluster.config.Space, Worker: "west",
		Entity: clusterID, Operation: "plan", OperationID: plan.ID}
	proof := func(query v1.EventQuery, eventType string, count int) []v1.Event {
		t.Helper()
		query.Type = eventType
		page, err := client.Events(cluster.ctx, query)
		if err != nil || len(page.Gap) != 0 || page.More || len(page.Events) != count {
			t.Fatalf("%s for %s: expected %d original events, got %+v, %v", eventType, query.OperationID, count, page, err)
		}
		for _, event := range page.Events {
			payload, ok := event.Payload.(map[string]any)
			if !ok || payload["operationScope"] != "plan" || event.OperationID != query.OperationID ||
				event.EventOrigin != v1.NativeRuntimeEvent || event.EntityID != clusterID || event.WorkerID != "west" ||
				event.CommandID != "" || event.TraceID == "" || event.SpanID == "" {
				t.Fatalf("incorrectly attributed %s: %+v", eventType, event)
			}
		}
		return page.Events
	}
	proof(query, "command.accepted", 3)
	commit := proof(query, "command.committed", 1)[0]
	proof(query, "command.replayed", 1)
	rejection := proof(query, "command.rejected", 1)[0]
	if payload := rejection.Payload.(map[string]any); payload["reason"] != "operation_conflict" {
		t.Fatalf("anchored replay conflict lacked its actual reason: %+v", rejection)
	}
	scheduled := waitForTimerEvent(t, cluster.ctx, client, v1.EventQuery{World: query.World, Space: query.Space,
		Worker: query.Worker, Entity: query.Entity, Operation: query.Operation, OperationID: query.OperationID,
		Type: "timer.scheduled"}, reserved.Timers[0].ID, "")
	durable, err := client.OperationReceipt(cluster.ctx, query.World, query.Space, clusterID, "plan", query.OperationID)
	if err != nil || !durable.Found || durable.Revision != reserved.Revision ||
		commit.Payload.(map[string]any)["revision"] != strconv.FormatInt(durable.Revision, 10) ||
		scheduled.Payload.(map[string]any)["revision"] != strconv.FormatInt(durable.Revision, 10) ||
		scheduled.TraceID != commit.TraceID || scheduled.StateVersion != commit.StateVersion {
		t.Fatalf("timer and command did not share the authoritative receipt: %+v %+v %+v %v", durable, commit, scheduled, err)
	}

	plan.ID, plan.Timers = "native-event-anchored-cancel", nil
	if err := cluster.call(cluster.ctx, cluster.west, "/v3/plan", plan, nil); err != nil {
		t.Fatal(err)
	}
	query.OperationID, query.Type, query.TimerID = plan.ID, "timer.cancelled", reserved.Timers[0].ID
	cancelled := waitForTimerEvent(t, cluster.ctx, client, query, query.TimerID, "")
	removed := failoverRecord(t, cluster.ctx, store, clusterID)
	removedReceipt, err := client.OperationReceipt(cluster.ctx, query.World, query.Space, clusterID, "plan", plan.ID)
	if err != nil || !removedReceipt.Found || removedReceipt.Revision != removed.Revision || len(removed.Timers) != 0 ||
		cancelled.Payload.(map[string]any)["revision"] != strconv.FormatInt(removed.Revision, 10) {
		t.Fatalf("cancellation must match the exact timer and anchored transaction: %+v %+v %v", removedReceipt, cancelled, err)
	}
	ops := "http://" + addresses[1]
	for outcome, expected := range map[string]uint64{"committed": 2, "replayed": 1, "error": 1, "fallback": 0} {
		name := fmt.Sprintf("dwe_world_anchored_plans_total{outcome=%q}", outcome)
		value, err := nativeMotionStat(cluster.ctx, cluster.client, ops, name)
		if err != nil || value != expected {
			t.Fatalf("anchored plan path %s = %d, want %d: %v", outcome, value, expected, err)
		}
	}
	t.Logf("native anchored schedule revision %d and cancellation revision %d matched the independent authoritative receipts",
		durable.Revision, removedReceipt.Revision)
}
