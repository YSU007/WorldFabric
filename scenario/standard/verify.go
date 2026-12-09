package standard

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario"
)

var verification = verificationRegistry()

func verificationRegistry() *scenario.Registry {
	registry, err := scenario.NewRegistry(verificationEntries()...)
	if err != nil {
		panic(err) // Only static definitions in this package are registered here.
	}
	return registry
}

func verificationEntries() []scenario.Entry {
	definitions := Definitions()
	entries := make([]scenario.Entry, 0, len(definitions)+3)
	for _, def := range definitions {
		if def.ID == idempotentCommandScenario {
			entries = append(entries, scenario.Entry{
				Definition: def.Definition, NewExecution: func() scenario.Execution { return idempotencyExecution(def) },
			})
			continue
		}
		action, distance := "march", 6.0
		if def.Profile == "mmo" {
			action, distance = "move", 12
		}
		entries = append(entries, scenario.Entry{
			Definition: def.Definition,
			NewExecution: func() scenario.Execution {
				s := crossingScenario{
					definition: def, sticky: def.ID == "slg-sticky",
					command: Command{ID: "verify-crossing", Action: action, Vector: foundation.Vec2{X: distance}, Speed: 10},
				}
				return s.execution()
			},
		})
	}
	return append(entries, verificationOnlyEntries()...)
}

func verificationOnlyEntries() []scenario.Entry {
	return []scenario.Entry{
		{Definition: performanceDefinition().Definition, NewExecution: performanceExecution},
		{Definition: debugObserverDefinition().Definition, NewExecution: debugObserverExecution},
		{Definition: playerObserverDefinition(), NewExecution: playerObserverExecution},
	}
}

// Verify and the headless entry point execute the same registered test.
func Verify(ctx context.Context, id string) scenario.Report { return verification.Run(ctx, id) }

func VerifyWithUpdates(ctx context.Context, id string, notify func(scenario.StepResult)) scenario.Report {
	return verification.RunWithUpdates(ctx, id, notify)
}

func Suites() []scenario.Suite {
	return []scenario.Suite{{
		SchemaVersion: scenario.Version, ID: "local-regressions", Name: "Local gameplay regressions",
		Cases: []string{"mmo-seamless", "slg-march", "slg-sticky", idempotentCommandScenario},
	}}
}

func VerifySuite(ctx context.Context, id string, notify func(string, scenario.StepResult)) scenario.SuiteReport {
	for _, suite := range Suites() {
		if suite.ID == id {
			return verification.RunSuite(ctx, suite, notify)
		}
	}
	return verification.RunSuite(ctx, scenario.Suite{SchemaVersion: scenario.Version, ID: id}, notify)
}

type crossingScenario struct {
	setup         projectSetup
	definition    Definition
	sticky        bool
	command       Command
	runner        *Runner
	state         State
	backend       v1.Backend
	caps          v1.Capabilities
	before        v1.Detail
	after         v1.Detail
	eventStart    v1.EventCursor
	timeBefore    int64
	playerBefore  PlayerView
	evidence      *scenario.RuntimeEvidence
	debugIDs      map[string]uint64
	tileBaselines map[string]v1.SpatialTilePage
}

func (s *crossingScenario) execution() scenario.Execution {
	steps := []scenario.Step{
		{ID: "initialize", Name: "initialize sandbox", Kind: scenario.Setup, Execute: s.initialize},
		{ID: "capabilities", Name: "discover runtime capabilities", Kind: scenario.Setup, Execute: s.checkCapabilities},
		{ID: "initial-actor", Name: "inspect initial canonical actor", Kind: scenario.AssertionStep, Execute: s.inspectInitial},
		{ID: "observation-baseline", Name: "sample native event cursor and metrics", Kind: scenario.Setup, Execute: s.observationBaseline},
		{ID: "crossing-command", Name: "commit crossing command", Kind: scenario.Command, Execute: s.cross},
		{ID: "await-east", Name: "cross spatial Cell boundary", Kind: scenario.Await, Execute: s.awaitEast},
		{ID: "entity-identity", Name: "preserve entity identity", Kind: scenario.AssertionStep, ContinueOnFailure: true,
			Execute: s.checkIdentity},
	}
	authority := scenario.Step{ID: "authority", Name: "advance authority and Epoch", Kind: scenario.AssertionStep,
		ContinueOnFailure: true, Execute: s.checkAuthority}
	if s.sticky {
		authority.Name = "retain original authority and Epoch"
	}
	steps = append(steps, authority,
		scenario.Step{ID: "native-events", Name: "verify native crossing events", Kind: scenario.AssertionStep,
			ContinueOnFailure: true, Execute: s.checkEvents},
		scenario.Step{ID: "runtime-metrics", Name: "verify runtime metrics", Kind: scenario.AssertionStep,
			ContinueOnFailure: true, Execute: s.checkMetrics},
	)
	if s.definition.Profile == "mmo" {
		steps = append(steps,
			scenario.Step{ID: "boundary-ghost", Name: "verify canonical Ghost replica and creation event", Kind: scenario.AssertionStep,
				ContinueOnFailure: true, Execute: s.checkGhost},
			scenario.Step{ID: "player-aoi", Name: "verify player AOI membership changed", Kind: scenario.AssertionStep,
				Execute: s.checkPlayerView},
		)
	}
	return scenario.Execution{
		Steps:      steps,
		InstanceID: func() string { return s.state.InstanceID },
		Evidence:   func() *scenario.RuntimeEvidence { return s.evidence },
		Cleanup:    s.cleanup,
	}
}

func (s *crossingScenario) initialize(ctx context.Context) error {
	s.runner = New(ctx)
	state, err := s.runner.load(ctx, s.definition.ID, s.setup)
	if err == nil {
		s.state = state
		_, s.backend = s.runner.Active()
	}
	return err
}

func (s *crossingScenario) checkCapabilities(ctx context.Context) error {
	caps, err := s.backend.Capabilities(ctx)
	if err != nil {
		return err
	}
	if len(caps.Spaces) == 0 || caps.Mode != s.definition.RuntimeMode || caps.Profile != s.definition.Profile {
		return fmt.Errorf("%w: in-process %s Space", scenario.ErrUnsupported, s.definition.Profile)
	}
	s.caps = caps
	s.evidence = &scenario.RuntimeEvidence{WorldID: caps.WorldID, SpaceID: caps.Spaces[0].ID, EntityID: s.state.Actor}
	available := slices.Concat(caps.Diagnostics, caps.Queries, caps.Control, caps.Spaces[0].Layers)
	if s.runner.current.mmo != nil {
		available = append(available, "player-aoi")
	}
	if s.runner.current.slg != nil && slices.Contains(s.state.Commands, "march") {
		available = append(available, "routes")
	}
	return scenario.Supports(s.definition.Requires, available)
}

func (s *crossingScenario) entity(ctx context.Context) (v1.Detail, error) {
	return s.backend.Entity(ctx, s.caps.WorldID, s.caps.Spaces[0].ID, s.state.Actor)
}

func (s *crossingScenario) inspectInitial(ctx context.Context) error {
	var err error
	s.before, err = s.entity(ctx)
	if err != nil {
		return err
	}
	if s.before.SpatialCell != "west" {
		return fmt.Errorf("initial spatial Cell %q", s.before.SpatialCell)
	}
	if s.definition.Profile == "mmo" {
		s.playerBefore, err = s.runner.PlayerView(ctx, s.state.InstanceID)
	}
	return err
}

func (s *crossingScenario) cross(ctx context.Context) error {
	s.command.InstanceID = s.state.InstanceID
	result, err := s.runner.Command(ctx, s.command)
	if err == nil && !result.Accepted {
		return errors.New(result.Message)
	}
	return err
}

func (s *crossingScenario) awaitEast(ctx context.Context) error {
	var err error
	s.after, err = waitForCell(ctx, func() (v1.Detail, error) { return s.entity(ctx) }, "east")
	return err
}

func (s *crossingScenario) checkIdentity(context.Context) error {
	if s.after.ID != s.before.ID {
		return fmt.Errorf("entity changed from %d to %d", s.before.ID, s.after.ID)
	}
	return nil
}

func (s *crossingScenario) checkAuthority(context.Context) error {
	if s.sticky {
		if s.after.AuthorityCell != s.before.AuthorityCell || s.after.Epoch != s.before.Epoch {
			return fmt.Errorf("sticky authority changed to %s at Epoch %d", s.after.AuthorityCell, s.after.Epoch)
		}
	} else if s.after.AuthorityCell != "east" || s.after.Epoch <= s.before.Epoch {
		return fmt.Errorf("authority %s at Epoch %d", s.after.AuthorityCell, s.after.Epoch)
	}
	return nil
}

func (s *crossingScenario) checkPlayerView(ctx context.Context) error {
	if len(s.playerBefore.Visible) == 0 {
		return errors.New("initial player AOI was empty")
	}
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	var entered, left bool
	for {
		view, err := s.runner.PlayerView(ctx, s.state.InstanceID)
		if err != nil {
			return err
		}
		if view.Actor != s.state.Actor || view.Sequence <= s.playerBefore.Sequence || len(view.Visible) == 0 {
			return errors.New("invalid player AOI after crossing")
		}
		visible := make(map[foundation.EntityID]struct{}, len(view.Visible))
		for _, entity := range view.Visible {
			if _, duplicate := visible[entity.ID]; duplicate {
				return fmt.Errorf("player AOI duplicated logical entity %d", entity.ID)
			}
			visible[entity.ID] = struct{}{}
		}
		entered = entered || len(view.Entered) > 0
		left = left || len(view.Left) > 0
		if entered && left {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("player AOI did not report both an entry and a departure after crossing: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

func (s *crossingScenario) cleanup(context.Context) error {
	if s.runner == nil {
		return nil
	}
	s.runner.Stop()
	if _, backend := s.runner.Active(); backend != nil {
		return errors.New("the sandbox is still active")
	}
	return nil
}

func waitForCell(ctx context.Context, entity func() (v1.Detail, error), cell foundation.CellID) (v1.Detail, error) {
	ticker := time.NewTicker(30 * time.Millisecond)
	defer ticker.Stop()
	for {
		current, err := entity()
		if err != nil || current.SpatialCell == cell {
			return current, err
		}
		select {
		case <-ctx.Done():
			return current, fmt.Errorf("last spatial Cell %q: %w", current.SpatialCell, ctx.Err())
		case <-ticker.C:
		}
	}
}
