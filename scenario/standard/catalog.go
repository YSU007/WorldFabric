package standard

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"slices"
	"strings"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/runtimeevents"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario"
)

const (
	catalogLimit           = 64 << 10
	DefaultScenarioTimeout = 6 * time.Second
	DefaultSuiteTimeout    = 25 * time.Second
	MaxRunTimeout          = 2 * time.Minute
)

type Catalog struct {
	definitions []Definition
	suites      []scenario.Suite
	registry    *scenario.Registry
}

type projectCase struct {
	ID                string           `json:"id"`
	Name              string           `json:"name"`
	Description       string           `json:"description,omitempty"`
	Tags              []string         `json:"tags,omitempty"`
	Base              string           `json:"base"`
	Requires          []string         `json:"requires,omitempty"`
	RequiredResources ProjectResources `json:"requiredResources,omitzero"`
	TimeoutMS         int              `json:"timeoutMs,omitempty"`
	Steps             []projectStep    `json:"steps"`
	projectSetup
}

type projectStep struct {
	ID           string                     `json:"id"`
	Kind         string                     `json:"kind"`
	Effective    *profile.PlayerAOISettings `json:"effectiveAOI,omitempty"`
	Override     *profile.PlayerAOIOverride `json:"playerAOI,omitempty"`
	Members      []string                   `json:"members,omitempty"`
	TileCount    *uint64                    `json:"entityCount,string,omitempty"`
	TileKind     string                     `json:"entityKind,omitempty"`
	TileBaseline string                     `json:"tileBaseline,omitempty"`
	Vector       *foundation.Vec2           `json:"vector,omitempty"`
	Cell         foundation.CellID          `json:"cell,omitempty"`
	Epoch        string                     `json:"epoch,omitempty"`
	Event        string                     `json:"event,omitempty"`
	TimeoutMS    int                        `json:"timeoutMs,omitempty"`
	Debug        *projectDebugObserver      `json:"debugObserver,omitempty"`
}

// OpenCatalog reads an explicitly configured local project scenario file.
func OpenCatalog(path string) (*Catalog, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > catalogLimit {
		return nil, errors.New("project scenario catalog requires a regular file at most 64 KiB")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return ReadCatalog(file)
}

func ReadCatalog(input io.Reader) (*Catalog, error) {
	data, err := io.ReadAll(io.LimitReader(input, catalogLimit+1))
	if err != nil {
		return nil, err
	}
	if len(data) > catalogLimit {
		return nil, errors.New("project scenario catalog exceeds 64 KiB")
	}
	var draft struct {
		SchemaVersion string           `json:"schemaVersion"`
		Cases         []projectCase    `json:"cases"`
		Suites        []scenario.Suite `json:"suites,omitempty"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&draft); err != nil {
		return nil, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return nil, errors.New("project scenario catalog must contain one JSON document")
	}
	if draft.SchemaVersion != scenario.Version || len(draft.Cases) > 32 || len(draft.Suites) > 16 ||
		len(draft.Cases)+len(draft.Suites) == 0 {
		return nil, errors.New("project scenario catalog requires schema v1, up to 32 cases and up to 16 suites")
	}

	templates := make(map[string]Definition)
	for _, definition := range Definitions() {
		templates[definition.ID] = definition
	}
	catalog := &Catalog{}
	entries := verificationEntries()
	for _, definition := range draft.Cases {
		base, ok := templates[definition.Base]
		_, reserved := templates[definition.ID]
		if !ok || reserved || strings.TrimSpace(definition.Name) == "" || len(definition.Name) > 96 ||
			len(definition.Steps) == 0 || len(definition.Steps) > 16 || len(definition.Requires) > 16 ||
			len(definition.Description) > 300 || !definition.validSettings(base.Profile) {
			return nil, fmt.Errorf("invalid project scenario %q", definition.ID)
		}
		seen := make(map[string]bool)
		observers := make(map[string]bool)
		tileBaselines := make(map[string]string)
		for _, step := range definition.Steps {
			if seen[step.ID] || !validProjectStep(step) ||
				step.Kind == "assert-march-speed" && definition.Configuration.SLGSpeed == nil ||
				step.isPlayerAOIStep() && base.Profile != "mmo" || !step.trackDebugObserver(observers) ||
				!step.trackTileBaseline(tileBaselines) {
				return nil, fmt.Errorf("invalid step %q in project scenario %q", step.ID, definition.ID)
			}
			seen[step.ID] = true
		}
		custom := base
		custom.ID, custom.Name = definition.ID, definition.Name
		custom.RequiredResources = definition.RequiredResources
		custom.Description = definition.Description
		if custom.Description == "" {
			custom.Description = "Project test using the " + base.Name + " Runtime."
		}
		if definition.Tags != nil {
			custom.Tags = definition.Tags
		}
		if definition.TimeoutMS != 0 {
			custom.Timeout = time.Duration(definition.TimeoutMS) * time.Millisecond
		}
		custom.Requires = slices.Clone(base.Requires)
		required := make(map[string]bool, len(definition.Requires))
		for _, capability := range definition.Requires {
			if !validProjectIdentifier(capability) || required[capability] {
				return nil, fmt.Errorf("invalid required capability %q in project scenario %q", capability, definition.ID)
			}
			required[capability] = true
			if !slices.Contains(custom.Requires, capability) {
				custom.Requires = append(custom.Requires, capability)
			}
		}
		for _, step := range definition.Steps {
			for _, capability := range step.observationRequirements() {
				if !slices.Contains(custom.Requires, capability) {
					custom.Requires = append(custom.Requires, capability)
				}
			}
		}
		custom.Instructions, custom.Expected = "", ""
		catalog.definitions = append(catalog.definitions, custom)
		base.Requires = custom.Requires
		base.RequiredResources = custom.RequiredResources
		entries = append(entries, scenario.Entry{Definition: custom.Definition, NewExecution: func() scenario.Execution {
			return projectExecution(base, definition.projectSetup, definition.Steps)
		}})
	}
	slices.SortFunc(catalog.definitions, func(a, b Definition) int { return strings.Compare(a.ID, b.ID) })
	catalog.registry, err = scenario.NewRegistry(entries...)
	if err != nil {
		return nil, err
	}
	suiteIDs := make(map[string]bool, len(draft.Suites))
	for _, suite := range Suites() {
		suiteIDs[suite.ID] = true
	}
	for _, suite := range draft.Suites {
		if suiteIDs[suite.ID] || strings.TrimSpace(suite.Name) == "" || len(suite.Name) > 96 {
			return nil, fmt.Errorf("invalid or duplicate project suite %q", suite.ID)
		}
		if err := catalog.registry.ValidateSuite(suite); err != nil {
			return nil, err
		}
		suiteIDs[suite.ID] = true
		catalog.suites = append(catalog.suites, suite)
	}
	slices.SortFunc(catalog.suites, func(a, b scenario.Suite) int { return strings.Compare(a.ID, b.ID) })
	return catalog, nil
}

func validProjectIdentifier(id string) bool {
	return len(id) > 0 && len(id) <= 40 && !strings.ContainsFunc(id, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-')
	})
}

func validProjectStep(step projectStep) bool {
	if !validProjectIdentifier(step.ID) || step.TimeoutMS != 0 &&
		(step.Kind != "await-spatial" && step.Kind != "await-player-membership" && step.Kind != "await-debug-membership" || step.TimeoutMS < 100 || step.TimeoutMS > 30_000) {
		return false
	}
	if step.TileBaseline != "" && step.Kind != "assert-tile-revision" {
		return false
	}
	if _, debug := step.debugObserverOperation(); debug {
		return step.validDebugObserver()
	}
	if step.Debug != nil {
		return false
	}
	if len(step.observationRequirements()) != 0 {
		return step.validObservation()
	}
	if step.Effective != nil || step.Override != nil || step.Members != nil || step.TileCount != nil || step.TileKind != "" {
		return false
	}
	validCell := step.Cell == "west" || step.Cell == "east"
	switch step.Kind {
	case "input":
		return step.Vector != nil && math.Abs(step.Vector.X) <= 32 && math.Abs(step.Vector.Y) <= 32 &&
			step.Cell == "" && step.Epoch == "" && step.Event == ""
	case "await-spatial":
		return step.Vector == nil && validCell && step.Epoch == "" && step.Event == ""
	case "assert-authority":
		return step.Vector == nil && validCell && (step.Epoch == "same" || step.Epoch == "advanced") && step.Event == ""
	case "assert-native":
		return step.Vector == nil && step.Cell == "" && step.Epoch == "" &&
			slices.Contains([]string{runtimeevents.SpatialChanged, runtimeevents.LocalAuthorityChanged,
				runtimeevents.EntityChanged, runtimeevents.TimerFired}, step.Event)
	case "assert-progress", "assert-march-speed":
		return step.Vector == nil && step.Cell == "" && step.Epoch == "" && step.Event == ""
	default:
		return false
	}
}

func (c *Catalog) Definitions() []Definition {
	definitions := Definitions()
	if c != nil {
		for _, definition := range c.definitions {
			definition.Requires = slices.Clone(definition.Requires)
			definition.Tags = slices.Clone(definition.Tags)
			definitions = append(definitions, definition)
		}
	}
	for _, entry := range verificationOnlyEntries() {
		definitions = append(definitions, Definition{Definition: entry.Definition, Mode: "sandbox"})
	}
	return definitions
}

func (c *Catalog) Verify(ctx context.Context, id string, notify func(scenario.StepResult)) scenario.Report {
	if c != nil && slices.ContainsFunc(c.definitions, func(definition Definition) bool { return definition.ID == id }) {
		return c.registry.RunWithUpdates(ctx, id, notify)
	}
	return VerifyWithUpdates(ctx, id, notify)
}

func (c *Catalog) Suites() []scenario.Suite {
	suites := Suites()
	if c != nil {
		for _, suite := range c.suites {
			suite.Cases = slices.Clone(suite.Cases)
			suites = append(suites, suite)
		}
	}
	return suites
}

// ScenarioTimeout is the default run budget shared by Studio and the CLI.
func (c *Catalog) ScenarioTimeout(id string) time.Duration {
	if c != nil {
		for _, definition := range c.definitions {
			if definition.ID == id {
				return definition.Timeout
			}
		}
	}
	return DefaultScenarioTimeout
}

// SuiteTimeout accounts for the case budgets up to the shared suite limit.
func (c *Catalog) SuiteTimeout(id string) time.Duration {
	if c != nil {
		for _, suite := range c.suites {
			if suite.ID == id {
				var budget time.Duration
				for _, caseID := range suite.Cases {
					budget += c.ScenarioTimeout(caseID)
				}
				return min(max(budget, DefaultSuiteTimeout), MaxRunTimeout)
			}
		}
	}
	return DefaultSuiteTimeout
}

func (c *Catalog) VerifySuite(ctx context.Context, id string, notify func(string, scenario.StepResult)) scenario.SuiteReport {
	if c != nil {
		for _, suite := range c.suites {
			if suite.ID == id {
				return c.registry.RunSuite(ctx, suite, notify)
			}
		}
	}
	return VerifySuite(ctx, id, notify)
}

func projectExecution(base Definition, setup projectSetup, configured []projectStep) scenario.Execution {
	s := crossingScenario{definition: base, setup: setup}
	steps := []scenario.Step{
		{ID: "initialize", Name: "initialize sandbox", Kind: scenario.Setup, Execute: s.initialize},
		{ID: "capabilities", Name: "discover runtime capabilities", Kind: scenario.Setup, Execute: s.checkCapabilities},
	}
	if base.RequiredResources != (ProjectResources{}) {
		steps = append(steps, scenario.Step{ID: "required-resources", Name: "verify required Runtime resources", Kind: scenario.Setup,
			Execute: func(ctx context.Context) error { return base.RequiredResources.check(ctx, &s) }})
	}
	steps = append(steps,
		scenario.Step{ID: "initial-actor", Name: "inspect initial actor", Kind: scenario.Setup, Execute: func(ctx context.Context) error {
			if err := s.inspectInitial(ctx); err != nil {
				return err
			}
			if err := setup.recordInitial(s.before, s.evidence, base.Profile); err != nil {
				return err
			}
			return setup.recordPlayerAOI(ctx, &s)
		}},
		scenario.Step{ID: "observation-baseline", Name: "sample native event cursor and metrics", Kind: scenario.Setup, Execute: s.observationBaseline},
	)
	for _, config := range configured {
		step := scenario.Step{ID: "project-" + config.ID, Name: config.ID, Kind: scenario.AssertionStep}
		switch config.Kind {
		case "input":
			step.Kind = scenario.Command
			step.Execute = func(ctx context.Context) error {
				action := "march"
				if base.Profile == "mmo" {
					action = "move"
				}
				s.command = Command{ID: step.ID, Action: action, Vector: *config.Vector, Speed: setup.marchSpeed()}
				return s.cross(ctx)
			}
		case "await-spatial":
			step.Kind = scenario.Await
			step.Execute = func(ctx context.Context) error {
				budget := 4 * time.Second
				if config.TimeoutMS != 0 {
					budget = time.Duration(config.TimeoutMS) * time.Millisecond
				}
				wait, cancel := context.WithTimeout(ctx, budget)
				defer cancel()
				_, err := waitForCell(wait, func() (v1.Detail, error) { return s.entity(wait) }, config.Cell)
				return err
			}
		case "assert-authority":
			step.Execute = func(ctx context.Context) error {
				current, err := s.entity(ctx)
				if err != nil {
					return err
				}
				same := current.Epoch == s.before.Epoch && config.Epoch == "same"
				advanced := current.Epoch > s.before.Epoch && config.Epoch == "advanced"
				if current.ID != s.before.ID || current.AuthorityCell != config.Cell || !same && !advanced {
					return fmt.Errorf("entity %d has authority %s at Epoch %d (initial Epoch %d)",
						current.ID, current.AuthorityCell, current.Epoch, s.before.Epoch)
				}
				return nil
			}
		case "assert-native":
			step.Execute = func(ctx context.Context) error {
				page, err := s.events(ctx, s.eventStart)
				if err != nil {
					return err
				}
				for _, event := range page.Events {
					if event.EventOrigin == v1.NativeRuntimeEvent && event.Type == config.Event &&
						event.SourceGeneration == s.eventStart.Generation && event.EntityID == s.state.Actor &&
						event.InstanceID == s.state.InstanceID {
						s.evidence.Events = append(s.evidence.Events, event)
						return nil
					}
				}
				return fmt.Errorf("missing native event %q for the canonical actor", config.Event)
			}
		case "assert-progress":
			step.Execute = s.checkMetrics
		case "assert-march-speed":
			step.Execute = func(ctx context.Context) error { return setup.checkMarchSpeed(ctx, &s) }
		default:
			step = s.projectObservationStep(step, config)
		}
		steps = append(steps, step)
	}
	return scenario.Execution{Steps: steps, InstanceID: func() string { return s.state.InstanceID },
		Evidence: func() *scenario.RuntimeEvidence { return s.evidence }, Cleanup: s.cleanup}
}
