package standard

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"distributed_world_engine/internal/runtimeevents"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/scenario"
)

const idempotentCommandScenario = "mmo-idempotent-command"

type idempotencyRun struct {
	*crossingScenario
	initial, after, replayed v1.Detail
	initialHealth            uint64
}

func idempotencyExecution(definition Definition) scenario.Execution {
	run := &idempotencyRun{crossingScenario: &crossingScenario{
		definition: definition,
		command:    Command{ID: "verify-same-strike", Action: "strike"},
	}}
	return scenario.Execution{
		InstanceID: func() string { return run.state.InstanceID },
		Evidence:   func() *scenario.RuntimeEvidence { return run.evidence },
		Cleanup:    run.cleanup,
		Steps: []scenario.Step{
			{ID: "initialize", Name: "initialize sandbox", Kind: scenario.Setup, Execute: run.initialize},
			{ID: "capabilities", Name: "discover runtime capabilities", Kind: scenario.Setup, Execute: run.checkCapabilities},
			{ID: "target-baseline", Name: "read canonical guard before input", Kind: scenario.Setup, Execute: run.readBaseline},
			{ID: "first-strike", Name: "strike guard using the game command", Kind: scenario.Command, Execute: run.strike},
			{ID: "retry-strike", Name: "retry the same game command ID", Kind: scenario.Command, Execute: run.retry},
			{ID: "single-application", Name: "verify a single health and version change", Kind: scenario.AssertionStep, Execute: run.checkOutcome},
			{ID: "native-commit", Name: "verify a single native command commit", Kind: scenario.AssertionStep, Execute: run.checkNative},
		},
	}
}

func (r *idempotencyRun) target(ctx context.Context) (v1.Detail, error) {
	return r.backend.Entity(ctx, r.caps.WorldID, r.caps.Spaces[0].ID, r.state.Target)
}

func (r *idempotencyRun) readBaseline(ctx context.Context) error {
	var err error
	r.initial, err = r.target(ctx)
	if err != nil {
		return err
	}
	r.initialHealth, err = strconv.ParseUint(string(r.initial.Components[mmo.HealthKey]), 10, 64)
	if err != nil || r.initialHealth == 0 {
		return errors.New("the canonical guard has no public health")
	}
	r.evidence.EntityID = r.state.Target
	return nil
}

func (r *idempotencyRun) strike(ctx context.Context) error {
	if err := r.cross(ctx); err != nil {
		return err
	}
	var err error
	r.after, err = r.target(ctx)
	return err
}

func (r *idempotencyRun) retry(ctx context.Context) error {
	if err := r.cross(ctx); err != nil {
		return err
	}
	var err error
	r.replayed, err = r.target(ctx)
	return err
}

func (r *idempotencyRun) checkOutcome(context.Context) error {
	health := string(r.after.Components[mmo.HealthKey])
	// The isolated fixture uses the unchanged MMO configuration from the profile.
	damage := min(r.initialHealth, mmo.DefaultConfig().AttackDamage)
	if health != strconv.FormatUint(r.initialHealth-damage, 10) || r.after.Version != r.initial.Version+1 ||
		r.replayed.Version != r.after.Version || string(r.replayed.Components[mmo.HealthKey]) != health {
		return fmt.Errorf("same command ID changed guard state more or less than once: %d -> %s -> %s",
			r.initialHealth, health, r.replayed.Components[mmo.HealthKey])
	}
	r.evidence.Measurements = []scenario.Measurement{
		{Name: "initial_health", Value: strconv.FormatUint(r.initialHealth, 10), Unit: "health", Source: mmo.HealthKey},
		{Name: "committed_health", Value: health, Unit: "health", Source: mmo.HealthKey},
		{Name: "retry_health", Value: string(r.replayed.Components[mmo.HealthKey]), Unit: "health", Source: mmo.HealthKey},
	}
	return nil
}

func (r *idempotencyRun) checkNative(ctx context.Context) error {
	reader, ok := r.backend.(v1.EventReader)
	if !ok {
		return fmt.Errorf("%w: native command events", scenario.ErrUnsupported)
	}
	page, err := reader.Events(ctx, v1.EventQuery{World: r.caps.WorldID, Space: r.caps.Spaces[0].ID,
		Entity: r.state.Target, Type: runtimeevents.CommandCommitted})
	if err != nil {
		return err
	}
	if len(page.Gap) != 0 || page.More || len(page.Events) != 1 {
		return errors.New("did not observe exactly one guard command commit")
	}
	commit := page.Events[0]
	if commit.InstanceID != r.state.InstanceID || commit.EntityID != r.state.Target ||
		commit.EventOrigin != v1.NativeRuntimeEvent || commit.CommandID == "" {
		return errors.New("guard command commit has incorrect Runtime provenance")
	}
	r.evidence.Events = append(r.evidence.Events, commit)
	return nil
}
