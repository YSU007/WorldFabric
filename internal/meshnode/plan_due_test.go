package meshnode

import (
	"context"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
)

func TestDurablePlanAdmissionKeepsElapsedTimersExactlyOnce(t *testing.T) {
	t.Run("original", func(t *testing.T) { assertDurablePlanAdmissionKeepsElapsedTimers(t, false) })
	t.Run("anchored", func(t *testing.T) { assertDurablePlanAdmissionKeepsElapsedTimers(t, true) })
}

func assertDurablePlanAdmissionKeepsElapsedTimers(t *testing.T, anchored bool) {
	t.Helper()
	ctx := context.Background()
	n := newTickFixture(t, authoritykv.NewMemory())
	n.config.SimulationMode = simulation.EventDriven
	n.config.EventAnchoredPlans = anchored
	n.config.EventLimit = 4
	start, err := n.store.Create(ctx, n.identity(), entity.Spec{Kind: "army"})
	if err != nil {
		t.Fatal(err)
	}
	if anchored {
		if err := n.install(start); err != nil {
			t.Fatal(err)
		}
	}
	patch := func(value string) entity.Command {
		return entity.Command{Target: start.Authority.Entity, Kind: entity.SetComponent, Key: "march",
			Component: entity.Component{Public: true, Data: []byte(value)}}
	}
	now := time.Now()
	plan := simulation.Plan{ID: "late-admission", Group: "march", Command: patch("active"),
		Timers: []simulation.TimedCommand{
			{At: now.Add(-2 * time.Second), Command: patch("waypoint")},
			{At: now.Add(-time.Second), Command: patch("arrived")},
		},
	}
	if err := n.SubmitPlan(ctx, plan); err != nil {
		t.Fatal(err)
	}
	admitted := readTickMover(t, n, start.Authority.Entity)
	if string(admitted.State.Components["march"].Data) != "active" || len(admitted.Timers) != 2 ||
		!admitted.Timers[0].At.Equal(plan.Timers[0].At) || !admitted.Timers[1].At.Equal(plan.Timers[1].At) {
		t.Fatalf("admission failed to persist the atomic initial patch and deadlines: %+v", admitted)
	}
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := n.SubmitPlan(ctx, plan); err != nil {
			t.Fatal(err)
		}
		if err := n.tick(ctx); err != nil {
			t.Fatal(err)
		}
	}
	end := readTickMover(t, n, start.Authority.Entity)
	if end.State.Version != start.State.Version+3 || len(end.Timers) != 0 || string(end.State.Components["march"].Data) != "arrived" {
		t.Fatalf("elapsed events settled out of order or repeated: %+v", end)
	}
	if anchored && (n.load.anchoredPlanWrites.Load() != 1 || n.load.anchoredPlanReplays.Load() != 2) {
		t.Fatal("the anchored path did not commit and replay the original plan")
	}
	var entries int
	if _, err := n.store.ReplayJournal(ctx, 0, func(entry authority.JournalEntry) error {
		if entry.Entity == start.Authority.Entity {
			entries++
		}
		return nil
	}); err != nil || entries != 3 {
		t.Fatalf("expected one journal entry for admission and for each timer: %d %v", entries, err)
	}
}
