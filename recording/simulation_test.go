package recording

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"testing"

	"distributed_world_engine/internal/runtimeevents"
)

func TestSimulationReplayRepeatsRealAuthorityAndTimerResults(t *testing.T) {
	ctx := context.Background()
	plan := PlanCrossing(1729)
	first, err := RecordSimulation(ctx, plan)
	if err != nil {
		t.Fatal(err)
	}
	second, err := RecordSimulation(ctx, PlanCrossing(1729))
	if err != nil || !reflect.DeepEqual(first, second) {
		t.Fatalf("the same seeded Runtime did not produce identical checkpoints: %v", err)
	}
	if !slices.ContainsFunc(first.Steps[2].Events, func(event SimulationEvent) bool {
		return event.Type == runtimeevents.LocalAuthorityChanged && event.Cell == "east" && event.Epoch == 2
	}) {
		t.Fatal("the real Runtime did not report the expected Cell ownership change")
	}
	var timers []string
	for _, event := range first.Steps[4].Events {
		if event.Type == runtimeevents.TimerFired && event.Outcome == "applied" {
			timers = append(timers, event.TimerID)
		}
	}
	if !slices.Equal(timers, []string{"1", "2"}) {
		t.Fatalf("equal-deadline timers did not keep insertion order: %v", timers)
	}
	raw, err := json.Marshal(first)
	if err != nil {
		t.Fatal(err)
	}
	var restored SimulationArchive
	if err := json.Unmarshal(raw, &restored); err != nil {
		t.Fatal(err)
	}
	result, err := VerifySimulation(ctx, restored)
	if err != nil || !result.Matched || result.ExecutedSteps != len(plan.Inputs) ||
		result.FinalDigest != first.Steps[len(first.Steps)-1].Digest {
		t.Fatalf("input replay diverged unexpectedly: %+v %v", result, err)
	}

	restored.Plan.Inputs[2].Position.X++
	result, err = VerifySimulation(ctx, restored)
	if err != nil || result.Matched || result.Divergence == nil || result.Divergence.Step != 3 ||
		result.Divergence.Reason != "state_digest" {
		t.Fatalf("failed to locate the first divergent input: %+v %v", result, err)
	}

	snapshotChanged := second
	snapshotChanged.InitialState.Entities[0].Position.X++
	result, err = VerifySimulation(ctx, snapshotChanged)
	if err != nil || result.Matched || result.Divergence == nil || result.Divergence.Step != 0 ||
		result.Divergence.Reason != "state_digest" || result.Divergence.Expected.Digest == result.Divergence.Actual.Digest {
		t.Fatalf("failed to detect the first divergent state snapshot: %+v %v", result, err)
	}

	first.Steps[0].Events = nil
	result, err = VerifySimulation(ctx, first)
	if err != nil || result.Matched || result.Divergence == nil || result.Divergence.Step != 1 ||
		result.Divergence.Reason != "runtime_events" {
		t.Fatalf("failed to detect divergent Runtime events: %+v %v", result, err)
	}
}

func TestSimulationRejectsUnsupportedRuntimeContract(t *testing.T) {
	archive, err := RecordSimulation(context.Background(), PlanCrossing(1))
	if err != nil {
		t.Fatal(err)
	}
	archive.Runtime = "durable-mesh"
	if _, err := VerifySimulation(context.Background(), archive); err == nil {
		t.Fatal("claimed deterministic replay of a distributed Runtime")
	}
}
