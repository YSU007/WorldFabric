package scenario_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"distributed_world_engine/scenario"
	"distributed_world_engine/scenario/standard"
)

func TestRegistryReportsBlockedAndRunsCleanupAfterCancellation(t *testing.T) {
	for _, tc := range []struct {
		id      string
		status  string
		timeout time.Duration
		run     func(context.Context, context.CancelFunc) error
	}{
		{"unavailable", scenario.Blocked, time.Second, func(context.Context, context.CancelFunc) error {
			return scenario.Supports([]string{"native-events"}, []string{"entity"})
		}},
		{"cancelled", scenario.Failed, time.Second, func(ctx context.Context, cancel context.CancelFunc) error {
			cancel()
			return ctx.Err()
		}},
		{"timed-out", scenario.Failed, 5 * time.Millisecond, func(ctx context.Context, _ context.CancelFunc) error {
			<-ctx.Done()
			return ctx.Err()
		}},
	} {
		t.Run(tc.id, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var cleaned, startedCommand bool
			requires := []string{"entity"}
			registry, err := scenario.NewRegistry(scenario.Entry{
				Definition: scenario.Definition{SchemaVersion: scenario.Version, ID: tc.id, Name: tc.id, Timeout: tc.timeout, Requires: requires},
				NewExecution: func() scenario.Execution {
					return scenario.Execution{
						Steps: []scenario.Step{
							{ID: "check", Name: "capability", Kind: scenario.Setup, ContinueOnFailure: true,
								Execute: func(ctx context.Context) error { return tc.run(ctx, cancel) }},
							{ID: "command", Name: "mutate", Kind: scenario.Command, Execute: func(context.Context) error {
								startedCommand = true
								return errors.New("unexpected command")
							}},
						},
						Cleanup: func(ctx context.Context) error { cleaned = true; return ctx.Err() },
					}
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			requires[0] = "mutated"
			definitions := registry.Definitions()
			if definitions[0].Requires[0] != "entity" {
				t.Fatal("registration did not isolate caller data")
			}
			definitions[0].Requires[0] = "second mutation"
			if registry.Definitions()[0].Requires[0] != "entity" {
				t.Fatal("catalog exposed mutable registry data")
			}
			report := registry.Run(ctx, tc.id)
			if !cleaned || startedCommand || report.Passed || report.Status != tc.status ||
				len(report.Steps) != 2 || report.Steps[1].ID != "cleanup" || !report.Steps[1].Passed {
				t.Fatalf("unexpected report or cleanup %+v", report)
			}
		})
	}
}

func TestProgrammaticScenarioRunsCustomAssertionAgainstWorld(t *testing.T) {
	registry, err := scenario.NewRegistry(scenario.Entry{
		Definition: scenario.Definition{
			SchemaVersion: scenario.Version, ID: "local-health", Name: "Actor health",
			RuntimeMode: "in-process", Profile: "mmo", Timeout: 3 * time.Second,
		},
		NewExecution: func() scenario.Execution {
			var runner *standard.Runner
			var state standard.State
			return scenario.Execution{
				Steps: []scenario.Step{
					{ID: "spawn-actor", Kind: scenario.Setup, Name: "start real MMO", Execute: func(ctx context.Context) error {
						runner = standard.New(ctx)
						var err error
						state, err = runner.Load(ctx, "mmo-seamless")
						return err
					}},
					{ID: "assert-actor", Kind: scenario.AssertionStep, Name: "assert canonical actor", Execute: func(ctx context.Context) error {
						_, source := runner.Active()
						caps, err := source.Capabilities(ctx)
						if err != nil {
							return err
						}
						if len(caps.Spaces) != 1 {
							return errors.New("missing MMO Space")
						}
						entity, err := source.Entity(ctx, caps.WorldID, caps.Spaces[0].ID, state.Actor)
						if err != nil {
							return err
						}
						if entity.ID != state.Actor || entity.AuthorityCell != "west" {
							return errors.New("unexpected canonical actor identity or authority")
						}
						return nil
					}},
				},
				InstanceID: func() string { return state.InstanceID },
				Cleanup: func(context.Context) error {
					if runner != nil {
						runner.Stop()
					}
					return nil
				},
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	report := registry.Run(context.Background(), "local-health")
	if !report.Passed || report.InstanceID == "" || len(report.Steps) != 3 {
		t.Fatalf("custom assertion did not run against a real World: %+v", report)
	}
}
