package standard

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"distributed_world_engine/scenario"
	"distributed_world_engine/scenario/load"
)

func performanceDefinition() Definition {
	return Definition{Definition: scenario.Definition{
		SchemaVersion: scenario.Version, ID: "performance-regression", Name: "Local performance regression",
		Description: "Measure actual world ticks and Management reads with a bounded fixture.",
		Tags:        []string{"performance"}, RuntimeMode: "in-process", Profile: "benchmark",
		Requires: []string{"fixed-tick", "management-viewport"}, Timeout: DefaultScenarioTimeout,
	}, Mode: "sandbox"}
}

type performanceRun struct {
	report load.Report
}

func performanceExecution() scenario.Execution {
	run := &performanceRun{}
	return scenario.Execution{Evidence: run.evidence, Steps: []scenario.Step{
		{ID: "measure", Name: "Measure fresh Runtime and Management phases", Kind: scenario.Setup, Execute: run.measure},
		{ID: "tick-budget", Name: "Verify real Tick cadence and work budget", Kind: scenario.AssertionStep,
			ContinueOnFailure: true, Execute: run.assertTicks},
		{ID: "viewport-budget", Name: "Verify actual Management viewport and response budget", Kind: scenario.AssertionStep,
			Execute: run.assertViewport},
	}}
}

func (r *performanceRun) measure(ctx context.Context) error {
	config := load.DefaultConfig()
	config.DurationMS = 1000
	var err error
	r.report, err = load.Run(ctx, config)
	return err
}

func (r *performanceRun) assertTicks(context.Context) error {
	if len(r.report.Phases) != 3 {
		return fmt.Errorf("expected three measured comparison phases, found %d", len(r.report.Phases))
	}
	// A callback exactly at the end of the window can arrive after cancellation.
	minTicks := int(time.Duration(r.report.Config.DurationMS)*time.Millisecond/load.TickInterval) - 1
	for _, phase := range r.report.Phases {
		if phase.EngineTicks < minTicks || phase.EngineTicks != phase.TickLatency.Samples ||
			phase.TickLatency.P95NS <= 0 || phase.TickLatency.P95NS >= load.TickInterval.Nanoseconds() {
			return fmt.Errorf("%s observed %d ticks, P95 %d ns, expected at least %d ticks within the %s period",
				phase.Mode, phase.EngineTicks, phase.TickLatency.P95NS, minTicks, load.TickInterval)
		}
	}
	return nil
}

func (r *performanceRun) assertViewport(context.Context) error {
	config := r.report.Config
	minSamples := config.DurationMS/config.IntervalMS - 1
	interval := time.Duration(config.IntervalMS) * time.Millisecond
	for _, phase := range r.report.Phases {
		if phase.Mode != load.ManagementLive {
			continue
		}
		api := phase.ManagementLatency
		if phase.ObservedEntities == nil || *phase.ObservedEntities != config.Visible || phase.ViewSamples < minSamples ||
			api == nil || api.Samples < phase.ViewSamples || api.P95NS <= 0 || api.P95NS >= interval.Nanoseconds() {
			return fmt.Errorf("Management viewport completed %d samples with a %s observation interval",
				phase.ViewSamples, interval)
		}
		return nil
	}
	return errors.New("missing live Management phase")
}

func (r *performanceRun) evidence() *scenario.RuntimeEvidence {
	if len(r.report.Phases) == 0 {
		return nil
	}
	result := &scenario.RuntimeEvidence{WorldID: load.WorldID, SpaceID: load.SpaceID}
	for _, phase := range r.report.Phases {
		result.Measurements = append(result.Measurements,
			measurement(phase.Mode, "completed_ticks", int64(phase.EngineTicks), "ticks"),
			measurement(phase.Mode, "tick_execution_p95", phase.TickLatency.P95NS, "ns"),
		)
		if api := phase.ManagementLatency; api != nil {
			result.Measurements = append(result.Measurements,
				measurement(phase.Mode, "validated_viewports", int64(phase.ViewSamples), "samples"),
				measurement(phase.Mode, "management_response_p95", api.P95NS, "ns"),
			)
		}
	}
	return result
}

func measurement(phase, name string, value int64, unit string) scenario.Measurement {
	return scenario.Measurement{Name: phase + "." + name, Value: strconv.FormatInt(value, 10), Unit: unit, Source: "scenario.load"}
}
