package standard_test

import (
	"context"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario"
	"distributed_world_engine/scenario/standard"
)

func TestProjectCatalogRunsNativeScenario(t *testing.T) {
	catalog, err := standard.OpenCatalog("testdata/project-catalog.json")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(catalog.Definitions(), func(d standard.Definition) bool { return d.ID == "project-east-crossing" }) {
		t.Fatal("project definition not listed")
	}
	ctx, stop := context.WithTimeout(context.Background(), 6*time.Second)
	defer stop()
	report := catalog.Verify(ctx, "project-east-crossing", nil)
	if !report.Passed || report.Evidence == nil || report.Evidence.EntityID == 0 || report.InstanceID == "" {
		t.Fatalf("scenario did not verify actual Runtime: %+v", report)
	}
	if len(report.Evidence.Events) != 1 || report.Evidence.Events[0].EventOrigin != v1.NativeRuntimeEvent ||
		report.Evidence.Events[0].Type != "authority.local.changed" || report.Evidence.Events[0].InstanceID != report.InstanceID ||
		report.Evidence.Events[0].CellID != "east" || report.Evidence.Events[0].LogicalTick == nil ||
		len(report.Evidence.Metrics) != 2 || report.Steps[len(report.Steps)-1].ID != "cleanup" ||
		!report.Steps[len(report.Steps)-1].Passed {
		t.Fatalf("missing native event, Runtime metrics or cleanup: %+v", report)
	}
}

func TestProjectCatalogRejectsUntrustedSteps(t *testing.T) {
	data, err := os.ReadFile("testdata/project-catalog.json")
	if err != nil {
		t.Fatal(err)
	}
	source := string(data)
	for _, test := range []struct{ name, document string }{
		{"unknown action", strings.Replace(source, `"input"`, `"shell"`, 1)},
		{"unexpected path", strings.Replace(source, `"kind": "input"`, `"path": "/tmp", "kind": "input"`, 1)},
		{"standard id collision", strings.Replace(source, `"project-east-crossing"`, `"mmo-seamless"`, 1)},
		{"absent template", strings.Replace(source, `"mmo-seamless"`, `"external-runtime"`, 1)},
		{"unbounded input", strings.Replace(source, `"X": 12`, `"X": 100000`, 1)},
		{"seed overflows uint64", strings.Replace(source, "18446744073709551615", "18446744073709551616", 1)},
		{"seed must be a JSON string", strings.Replace(source, `"18446744073709551615"`, `18446744073709551615`, 1)},
		{"spawn outside sandbox setup bounds", strings.Replace(source, `"X": -9`, `"X": 2`, 1)},
		{"unknown configuration", strings.Replace(source, `"mmoAOIRadius"`, `"instanceURL"`, 1)},
		{"profile-specific configuration", strings.Replace(source, `"mmoAOIRadius"`, `"slgMarchSpeed"`, 1)},
		{"negative resource minimum", strings.Replace(source, `"minEntities": 7`, `"minEntities": -1`, 1)},
		{"resource query budget", strings.Replace(source, `"minEntities": 7`, `"minEntities": 65`, 1)},
		{"undefined resource type", strings.Replace(source, `"minEntities": 7`, `"remoteHost": 7`, 1)},
		{"invalid zero radius", strings.Replace(source, `"mmoAOIRadius": 2`, `"mmoAOIRadius": 0`, 1)},
		{"duplicate tags", strings.Replace(source, `"authority", "mmo"`, `"mmo", "mmo"`, 1)},
		{"timeout beyond sandbox budget", strings.Replace(source, `"timeoutMs": 7000`, `"timeoutMs": 31000`, 1)},
		{"duplicate step ID", strings.Replace(source, `"wait-for-east"`, `"move-east"`, 1)},
		{"suite overrides standard ID", strings.Replace(source, `"project-authority-regressions"`, `"local-regressions"`, 1)},
		{"suite references an unregistered scenario", strings.Replace(source, `["project-east-crossing", "slg-sticky"]`, `["does-not-exist"]`, 1)},
		{"trailing object", source + "{}"},
		{"size limit", strings.Repeat(" ", 64<<10) + source},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := standard.ReadCatalog(strings.NewReader(test.document)); err == nil {
				t.Fatal("invalid catalog was accepted")
			}
		})
	}
}

func TestProjectCatalogExecutesOrderedSuitesInFreshRealRuntimes(t *testing.T) {
	catalog, err := standard.OpenCatalog("testdata/project-catalog.json")
	if err != nil {
		t.Fatal(err)
	}
	suites := catalog.Suites()
	if len(suites) != 3 || suites[0].ID != "local-regressions" || suites[1].ID != "project-authority-regressions" {
		t.Fatalf("project suites were not independently discoverable: %+v", suites)
	}
	suites[1].Cases[0] = "must-not-mutate-the-registry"
	ctx, stop := context.WithTimeout(context.Background(), 25*time.Second)
	defer stop()
	var cleanup []string
	result := catalog.VerifySuite(ctx, "project-authority-regressions", func(id string, step scenario.StepResult) {
		if step.ID == "cleanup" && step.Passed {
			cleanup = append(cleanup, id)
		}
	})
	expected := []string{"project-east-crossing", "slg-sticky"}
	if !result.Passed || !slices.Equal(cleanup, expected) || len(result.Reports) != len(expected) {
		t.Fatalf("suite did not finish both fresh Runtime cases in order: %+v", result)
	}
	inUse := make(map[string]bool)
	for index, item := range result.Reports {
		if item.Scenario != expected[index] || item.InstanceID == "" || inUse[item.InstanceID] ||
			item.Evidence == nil || item.Evidence.EntityID == 0 || len(item.Evidence.Events) == 0 {
			t.Fatalf("suite result did not include independent native Runtime evidence: %+v", item)
		}
		inUse[item.InstanceID] = true
	}
	mixed := catalog.VerifySuite(ctx, "project-diagnostic-outcomes", nil)
	expectedResults := []string{scenario.Failed, scenario.Blocked, scenario.Passed}
	if mixed.Status != scenario.Failed || len(mixed.Reports) != len(expectedResults) {
		t.Fatalf("failed or blocked case incorrectly stopped later scenarios: %+v", mixed)
	}
	for index, report := range mixed.Reports {
		if report.Status != expectedResults[index] {
			t.Fatalf("wrong status in case %s: %s", report.Scenario, report.Status)
		}
	}
}

func TestProjectCatalogAppliesSeedInitialStateAndProfileConfiguration(t *testing.T) {
	data, err := os.ReadFile("testdata/project-catalog.json")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	source := string(data)
	run := func(document string) (scenario.Report, map[string]string) {
		t.Helper()
		catalog, err := standard.ReadCatalog(strings.NewReader(document))
		if err != nil {
			t.Fatal(err)
		}
		const id = "project-east-crossing"
		defs := catalog.Definitions()
		index := slices.IndexFunc(defs, func(d standard.Definition) bool { return d.ID == id })
		if index < 0 || !strings.Contains(defs[index].Description, "seeded MMO scout") ||
			!slices.Equal(defs[index].Tags, []string{"authority", "mmo"}) {
			t.Fatalf("configured metadata is missing from discovery: %+v", defs)
		}
		defs[index].Tags[0] = "must-not-mutate-catalog"
		if catalog.Definitions()[index].Tags[0] != "authority" {
			t.Fatal("discovery mutated stored project tags")
		}
		report := catalog.Verify(ctx, id, nil)
		if !report.Passed || report.Evidence == nil {
			t.Fatalf("expected real Runtime to pass project assertions: %+v", report)
		}
		values := make(map[string]string, len(report.Evidence.Measurements))
		for _, measurement := range report.Evidence.Measurements {
			values[measurement.Name] = measurement.Value
		}
		return report, values
	}

	first, original := run(source)
	second, repeated := run(source)
	if first.InstanceID == "" || first.InstanceID == second.InstanceID || !maps.Equal(original, repeated) ||
		original["scenario.seed"] != "18446744073709551615" || original["initial.actor.x"] != "-9" ||
		original["initial.aoi.radius"] != "2" || original["initial.aoi.visible"] != "1" {
		t.Fatalf("fresh worlds disagree on the seeded configuration: %v vs %v", original, repeated)
	}
	_, largeAOI := run(strings.Replace(source, `"mmoAOIRadius": 2`, `"mmoAOIRadius": 32`, 1))
	count, err := strconv.Atoi(largeAOI["initial.aoi.visible"])
	if err != nil || count <= 1 || largeAOI["initial.aoi.radius"] != "32" || largeAOI["initial.actor.y"] != original["initial.actor.y"] {
		t.Fatalf("enlarging the actual MMO AOI did not increase real visibility: %v", largeAOI)
	}
	_, differentSeed := run(strings.Replace(source, "18446744073709551615", "0", 1))
	if differentSeed["initial.actor.y"] == original["initial.actor.y"] || differentSeed["initial.actor.x"] != "-9" {
		t.Fatalf("different seed did not select a distinct initial Runtime position: %v", differentSeed)
	}
}

func TestProjectCatalogReadsActualSLGConfiguredMarchAndEnforcesDeadline(t *testing.T) {
	const source = `{"schemaVersion":"v1","cases":[
	  {"id":"march","name":"Configured SLG march","base":"slg-march","initialState":{"actorPosition":{"X":-12,"Y":8}},
	   "configuration":{"slgMarchSpeed":13},"steps":[
	     {"id":"march-east","kind":"input","vector":{"X":12,"Y":8}},
	     {"id":"check-route-speed","kind":"assert-march-speed"}]},
	  {"id":"deadline","name":"Bounded unsuccessful await","base":"mmo-seamless","timeoutMs":100,"steps":[
	     {"id":"wait-idle","kind":"await-spatial","cell":"east"}]}
	]}`
	catalog, err := standard.ReadCatalog(strings.NewReader(source))
	if err != nil {
		t.Fatal(err)
	}
	march := catalog.Verify(context.Background(), "march", nil)
	if !march.Passed || march.Evidence == nil || !slices.ContainsFunc(march.Evidence.Measurements, func(value scenario.Measurement) bool {
		return value.Name == "slg.march.speed" && value.Value == "13.000000" && value.Source == "slg.player-route"
	}) {
		t.Fatalf("configured speed missing from actual SLG route: %+v", march)
	}
	deadline := catalog.Verify(context.Background(), "deadline", nil)
	last := deadline.Steps[len(deadline.Steps)-1]
	if deadline.Status != scenario.Failed || deadline.InstanceID == "" || last.ID != "cleanup" || !last.Passed ||
		!slices.ContainsFunc(deadline.Steps, func(step scenario.StepResult) bool {
			return step.ID == "project-wait-idle" && strings.Contains(step.Details, context.DeadlineExceeded.Error())
		}) {
		t.Fatalf("configured case deadline did not stop the actual await and clean up: %+v", deadline)
	}
}

func TestProjectCatalogChecksActualResourcesBeforeGameInput(t *testing.T) {
	catalog, err := standard.OpenCatalog("testdata/project-catalog.json")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	available := catalog.Verify(ctx, "project-local-resources", nil)
	if !available.Passed || available.Evidence == nil {
		t.Fatalf("six entities, two Cells and one Space were not verified: %+v", available)
	}
	expected := []scenario.Measurement{
		{Name: "resources.spaces", Value: "1", Unit: "spaces", Source: "management.capabilities"},
		{Name: "resources.cells", Value: "2", Unit: "cells", Source: "management.capabilities"},
		{Name: "resources.entities", Value: "6", Unit: "entities", Source: "management.snapshot"},
	}
	if !slices.Equal(available.Evidence.Measurements, expected) {
		t.Fatalf("missing scoped Runtime resource evidence: %+v", available.Evidence)
	}
	blocked := catalog.Verify(ctx, "project-required-resources-unavailable", nil)
	if blocked.Status != scenario.Blocked || blocked.InstanceID == "" || blocked.InstanceID == available.InstanceID ||
		blocked.Evidence == nil || !slices.Equal(blocked.Evidence.Measurements, expected[2:]) {
		t.Fatalf("insufficient resources did not produce a real blocked outcome: %+v", blocked)
	}
	if steps := blocked.Steps; len(steps) != 4 || steps[2].ID != "required-resources" || !strings.Contains(steps[2].Details, "required, Runtime reported 6") ||
		steps[3].ID != "cleanup" || !steps[3].Passed {
		t.Fatalf("blocked run did not terminate before game input and clean up: %+v", blocked.Steps)
	}
}

func TestProjectCatalogBudgetsSuiteWithinSharedRunLimit(t *testing.T) {
	source := `{"schemaVersion":"v1","cases":[
	   {"id":"slow","name":"Slow","base":"mmo-seamless","timeoutMs":30000,"steps":[
	     {"id":"await","kind":"await-spatial","cell":"east","timeoutMs":10000}]}
	 ],
	 "suites":[
	   {"schemaVersion":"v1","id":"two","name":"Two","cases":["slow","slow"]},
	   {"schemaVersion":"v1","id":"many","name":"Many","cases":["slow","slow","slow","slow","slow"]}
	 ]}`
	catalog, err := standard.ReadCatalog(strings.NewReader(source))
	if err != nil {
		t.Fatal(err)
	}
	if catalog.ScenarioTimeout("slow") != 30*time.Second || catalog.ScenarioTimeout("mmo-seamless") != 6*time.Second ||
		catalog.SuiteTimeout("two") != time.Minute || catalog.SuiteTimeout("many") != 2*time.Minute ||
		catalog.SuiteTimeout("local-regressions") != 25*time.Second {
		t.Fatal("unexpected project or built-in default budget")
	}
}

func TestProjectCatalogChecksObserverAndWorldTiles(t *testing.T) {
	source, err := os.ReadFile("testdata/project-catalog.json")
	if err != nil {
		t.Fatal(err)
	}
	input := string(source)
	invalid := map[string]string{
		"duplicate membership ID":   strings.Replace(input, `"members": ["1"]`, `"members": ["1", "1"]`, 1),
		"invalid tile kind":         strings.Replace(input, `"entityKind": "player"`, `"entityKind": "invalid\nvalue"`, 1),
		"unsupported tile depth":    strings.Replace(input, `"spatialTileDepth": 4`, `"spatialTileDepth": 9`, 1),
		"unbounded membership wait": strings.Replace(input, `"timeoutMs": 2000}`, `"timeoutMs": 30001}`, 1),
		"invalid override":          strings.Replace(input, `"radius": 2, "hysteresis": 0`, `"radius": -1, "hysteresis": 0`, 1),
	}
	for name, value := range invalid {
		t.Run(name, func(t *testing.T) {
			if _, err := standard.ReadCatalog(strings.NewReader(value)); err == nil {
				t.Fatal("invalid observation configuration was accepted")
			}
		})
	}
	const id = "project-observer-and-tiles"
	labels := map[string]string{
		"shrink-player-view.aoi.revision": "2", "check-actual-self.aoi.members": "1",
		"check-entire-space.tiles.entities": "6", "restore-profile.aoi.revision": "3",
		"check-player-tiles.tiles.entities": "1", "check-npc-tiles.tiles.entities": "5",
		"check-restored-view.aoi.members":  "3",
		"shrink-for-movement.aoi.revision": "4", "await-guard.aoi.members": "2",
	}
	verify := func(input string) scenario.Report {
		t.Helper()
		catalog, err := standard.ReadCatalog(strings.NewReader(input))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		defer cancel()
		report := catalog.Verify(ctx, id, nil)
		if len(report.Steps) == 0 || report.Steps[len(report.Steps)-1].ID != "cleanup" ||
			!report.Steps[len(report.Steps)-1].Passed {
			t.Fatalf("scenario did not release its sandbox: %+v", report)
		}
		return report
	}
	ok := verify(input)
	if !ok.Passed || ok.Evidence == nil || len(ok.Evidence.Measurements) != len(labels) {
		t.Fatalf("missing Runtime observation evidence: %+v", ok)
	}
	for _, value := range ok.Evidence.Measurements {
		if labels[value.Name] != value.Value {
			t.Errorf("unexpected Runtime measurement %+v", value)
		}
	}
	failed := verify(strings.Replace(input, `"entityCount": "6"`, `"entityCount": "5"`, 1))
	if failed.Passed || !slices.ContainsFunc(failed.Steps, func(step scenario.StepResult) bool {
		return step.ID == "project-check-entire-space" && !step.Passed
	}) {
		t.Fatalf("wrong expected tile count did not fail the actual assertion: %+v", failed)
	}
	failed = verify(strings.Replace(input, `"entityKind": "npc", "entityCount": "5"`, `"entityKind": "npc", "entityCount": "6"`, 1))
	if failed.Passed || !slices.ContainsFunc(failed.Steps, func(step scenario.StepResult) bool {
		return step.ID == "project-check-npc-tiles" && !step.Passed
	}) {
		t.Fatalf("wrong expected NPC count did not fail the actual assertion: %+v", failed)
	}
	failed = verify(strings.Replace(input, `"members": ["1", "2"], "timeoutMs": 2000`, `"members": ["64"], "timeoutMs": 150`, 1))
	if failed.Passed || !slices.ContainsFunc(failed.Steps, func(step scenario.StepResult) bool {
		return step.ID == "project-await-guard" && !step.Passed && strings.Contains(step.Details, "context deadline exceeded")
	}) {
		t.Fatalf("impossible membership did not time out and clean up: %+v", failed)
	}
}

func TestProjectCatalogReconcilesRealDebugObserver(t *testing.T) {
	source, err := os.ReadFile("testdata/project-catalog.json")
	if err != nil {
		t.Fatal(err)
	}
	const id = "project-debug-observer"
	verify := func(input string) scenario.Report {
		t.Helper()
		catalog, err := standard.ReadCatalog(strings.NewReader(input))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		defer cancel()
		report := catalog.Verify(ctx, id, nil)
		if len(report.Steps) == 0 || report.Steps[len(report.Steps)-1].ID != "cleanup" || !report.Steps[len(report.Steps)-1].Passed {
			t.Fatalf("Debug Observer scenario did not release its sandbox: %+v", report)
		}
		return report
	}
	measured := verify(string(source))
	if !measured.Passed || measured.Evidence == nil {
		t.Fatalf("no real Debug Observer report: %+v", measured)
	}
	observed := make(map[string]string)
	for _, value := range measured.Evidence.Measurements {
		if value.Source != "management.debug-observer" {
			t.Fatalf("unexpected measurement source: %+v", value)
		}
		observed[value.Name] = value.Value
	}
	if !maps.Equal(observed, map[string]string{"open.observer.revision": "1", "initial.observer.members": "1",
		"adjust.observer.revision": "2", "wider.observer.members": "2", "defaults.observer.revision": "3",
		"resync.observer.revision": "3", "after-resync.observer.members": "1"}) {
		t.Fatalf("unexpected actual membership or revisions: %v", observed)
	}

	falseAssertion := strings.Replace(string(source), `"members": ["1", "2"]`, `"members": ["1", "99"]`, 1)
	failed := verify(falseAssertion)
	if failed.Passed || !slices.ContainsFunc(failed.Steps, func(step scenario.StepResult) bool {
		return step.ID == "project-wider" && !step.Passed && strings.Contains(step.Details, "membership")
	}) {
		t.Fatalf("a false Debug Observer membership assertion must fail: %+v", failed)
	}
	for _, invalid := range []string{
		strings.Replace(string(source), `"alias": "survey", "target": "actor"`, `"alias": "different", "target": "actor"`, 1),
		strings.Replace(string(source), `"shape": "circle", "radius": 1`, `"shape": "circle", "radius": -1`, 1),
		strings.Replace(string(source), `"members": ["1", "2"]`, `"members": ["1", "01"]`, 1),
	} {
		if _, err := standard.ReadCatalog(strings.NewReader(invalid)); err == nil {
			t.Fatal("invalid Debug Observer specification was accepted")
		}
	}
}

func TestProjectCatalogAwaitsRealPeriodicDebugMembership(t *testing.T) {
	source, err := os.ReadFile("testdata/project-catalog.json")
	if err != nil {
		t.Fatal(err)
	}
	verify := func(data string) scenario.Report {
		t.Helper()
		catalog, err := standard.ReadCatalog(strings.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		report := catalog.Verify(ctx, "project-periodic-debug-observer", nil)
		if len(report.Steps) == 0 || report.Steps[len(report.Steps)-1].ID != "cleanup" || !report.Steps[len(report.Steps)-1].Passed {
			t.Fatalf("periodic scenario did not clean up its Runtime: %+v", report)
		}
		return report
	}
	passed := verify(string(source))
	if !passed.Passed || passed.Evidence == nil || !slices.ContainsFunc(passed.Evidence.Measurements, func(measurement scenario.Measurement) bool {
		return measurement.Name == "await-empty-survey.observer.members" && measurement.Value == "0" &&
			measurement.Source == "management.debug-observer"
	}) {
		t.Fatalf("real movement did not change the retained Debug sample: %+v", passed)
	}
	impossible := strings.Replace(string(source), `"timeoutMs": 3500, "members": []`, `"timeoutMs": 500, "members": ["99"]`, 1)
	failed := verify(impossible)
	if failed.Passed || !slices.ContainsFunc(failed.Steps, func(step scenario.StepResult) bool {
		return step.ID == "project-await-empty-survey" && step.Kind == scenario.Await && !step.Passed &&
			strings.Contains(step.Details, "deadline exceeded")
	}) {
		t.Fatalf("impossible membership did not time out: %+v", failed)
	}
	for _, invalid := range []string{
		strings.Replace(string(source), `"timeoutMs": 3500, "members": []`, `"timeoutMs": 99, "members": []`, 1),
		strings.Replace(string(source), `"timeoutMs": 3500, "members": []`, `"timeoutMs": 3500`, 1),
		strings.Replace(string(source), `"enabled": true, "updateIntervalMs": 250`, `"enabled": true, "updateIntervalMs": 249`, 1),
	} {
		if _, err := standard.ReadCatalog(strings.NewReader(invalid)); err == nil {
			t.Fatal("invalid periodic Debug Observer scenario accepted")
		}
	}
}

func TestProjectCatalogVerifiesActualTileRevision(t *testing.T) {
	source, err := os.ReadFile("testdata/project-catalog.json")
	if err != nil {
		t.Fatal(err)
	}
	verify := func(data string) scenario.Report {
		t.Helper()
		catalog, err := standard.ReadCatalog(strings.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		return catalog.Verify(ctx, "project-tile-revision", nil)
	}
	passed := verify(string(source))
	if !passed.Passed || passed.Evidence == nil {
		t.Fatalf("missing real cross-Cell tile observations: %+v", passed)
	}
	tileValues := map[string]string{}
	for _, measure := range passed.Evidence.Measurements {
		if measure.Source == "management.spatial-tiles (kind=player)" || measure.Source == "management.spatial-tiles" {
			tileValues[measure.Name] = measure.Value
		}
	}
	from, errFrom := strconv.ParseUint(tileValues["before-tiles.tiles.revision"], 10, 64)
	to, errTo := strconv.ParseUint(tileValues["after-tiles.tiles.revision"], 10, 64)
	if errFrom != nil || errTo != nil || from == 0 || to <= from || tileValues["world-total.tiles.entities"] != "1" {
		t.Fatalf("unexpected actual tile counts or revisions: %v", tileValues)
	}

	static := strings.Replace(string(source),
		`{"id": "cross-tile", "kind": "input", "vector": {"X": 12, "Y": 0}},`, "", 1)
	static = strings.Replace(static,
		`{"id": "wait-for-crossing", "kind": "await-spatial", "cell": "east"},`, "", 1)
	failed := verify(static)
	if failed.Passed || !slices.ContainsFunc(failed.Steps, func(step scenario.StepResult) bool {
		return step.ID == "project-after-tiles" && !step.Passed && strings.Contains(step.Details, "did not advance")
	}) {
		t.Fatalf("static world incorrectly passed a tile revision assertion: %+v", failed)
	}
	for _, invalid := range []string{
		strings.Replace(string(source), `"tileBaseline": "before-tiles"`, `"tileBaseline": "absent"`, 1),
		strings.Replace(string(source), `"entityKind": "player", "tileBaseline": "before-tiles"`,
			`"entityKind": "npc", "tileBaseline": "before-tiles"`, 1),
	} {
		if _, err := standard.ReadCatalog(strings.NewReader(invalid)); err == nil {
			t.Fatal("accepted missing or differently scoped tile baseline")
		}
	}
}
