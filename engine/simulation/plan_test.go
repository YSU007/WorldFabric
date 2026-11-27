package simulation_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
)

func TestPlanValidation(t *testing.T) {
	patch := entity.Command{Target: 1, Kind: entity.SetComponent, Key: "march"}
	move := entity.Command{Target: 1, Kind: entity.Move, Vector: foundation.Vec2{X: 1}}
	at := time.Unix(1_000, 0)
	plan := func() simulation.Plan {
		return simulation.Plan{ID: "march-1.0", Group: "march_1", Command: patch, Timers: []simulation.TimedCommand{
			{At: at, Command: move},
			{At: at.Add(time.Second), Command: patch},
		}}
	}
	if err := plan().Validate(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name       string
		change     func(*simulation.Plan)
		isDeadline bool
	}{
		{name: "missing ID", change: func(p *simulation.Plan) { p.ID = "" }},
		{name: "long ID", change: func(p *simulation.Plan) { p.ID = strings.Repeat("a", simulation.MaxPlanIDBytes+1) }},
		{name: "group slash", change: func(p *simulation.Plan) { p.Group = "army/march" }},
		{name: "bad initial kind", change: func(p *simulation.Plan) { p.Command = move }},
		{name: "foreign timer", change: func(p *simulation.Plan) { p.Timers[0].Command.Target++ }},
		{name: "disallowed timer", change: func(p *simulation.Plan) { p.Timers[0].Command.Kind = entity.Despawn }},
		{name: "too many timers", change: func(p *simulation.Plan) { p.Timers = make([]simulation.TimedCommand, simulation.MaxPlanTimers+1) }},
		{name: "same instant", isDeadline: true, change: func(p *simulation.Plan) { p.Timers[1].At = at.In(time.FixedZone("offset", 3600)) }},
		{name: "decreasing deadline", isDeadline: true, change: func(p *simulation.Plan) { p.Timers[1].At = at.Add(-time.Second) }},
		{name: "zero deadline", isDeadline: true, change: func(p *simulation.Plan) { p.Timers[0].At = time.Time{} }},
		{name: "absolute timestamp outside wire range", isDeadline: true, change: func(p *simulation.Plan) {
			p.Timers[0].At = time.Date(10_000, 1, 1, 0, 0, 0, 0, time.UTC)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := plan()
			tc.change(&input)
			err := input.Validate()
			if !errors.Is(err, simulation.ErrPlan) || (tc.isDeadline && !errors.Is(err, simulation.ErrDeadline)) {
				t.Fatalf("validation returned %v", err)
			}
		})
	}
}
