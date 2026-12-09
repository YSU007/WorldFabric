package load

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

func TestLoadMeasuresRealViewportAndRuntime(t *testing.T) {
	config := DefaultConfig()
	config.DurationMS = 1000
	config.Consumers = 2
	config.Observers, config.AOIRadius = 2, 24
	report, err := Run(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Phases) != 3 || report.Runtime != "in-process" {
		t.Fatalf("unexpected phase count or Runtime: %+v", report)
	}
	active := report.Phases[2]
	if active.Mode != ManagementLive || active.ObservedEntities == nil || *active.ObservedEntities != config.Visible ||
		active.ManagementLatency == nil || active.ManagementLatency.P99NS <= 0 || active.EngineTicks == 0 ||
		active.ViewSamples < config.Consumers || active.PageRequests < active.ViewSamples ||
		active.JSONBodyBytes == nil || *active.JSONBodyBytes == 0 {
		t.Fatalf("invalid measured viewport phase: %+v", active)
	}
	for _, phase := range report.Phases {
		observed := phase.RuntimeObservers
		if observed == nil || observed.Observers != config.Observers || observed.Radius != config.AOIRadius ||
			observed.Pulls < 2*config.Observers || observed.Enters < config.Observers || observed.Updates == 0 {
			t.Fatalf("invalid actual AOI workload for %s: %+v", phase.Mode, observed)
		}
	}
	for _, phase := range report.Phases[:2] {
		if phase.ManagementLatency != nil || phase.JSONBodyBytes != nil || phase.TickLatency.Samples != phase.EngineTicks {
			t.Fatalf("inactive Management phase reported fabricated observation measures: %+v", phase)
		}
	}
	var output bytes.Buffer
	if err := report.WriteCSV(&output); err != nil {
		t.Fatal(err)
	}
	records, err := csv.NewReader(&output).ReadAll()
	if err != nil || len(records) != 4 || len(records[0]) != len(records[3]) {
		t.Fatalf("invalid machine-readable CSV: %v", err)
	}
}

func TestLoadRejectsExcessResourcesAndHonorsCancellation(t *testing.T) {
	config := DefaultConfig()
	config.Movers = config.Entities + 1
	if _, err := Run(context.Background(), config); err != ErrConfig {
		t.Fatalf("unsupported resource scale: %v", err)
	}
	config = DefaultConfig()
	config.Layout = ClusteredLayout
	if err := config.Validate(); err != ErrConfig {
		t.Fatalf("unsupported clustered dimensions: %v", err)
	}
	config.Entities, config.Visible = 100_000, 10_000
	if err := config.Validate(); err != nil {
		t.Fatalf("supported clustered dimensions: %v", err)
	}
	config.Layout = "random"
	if err := config.Validate(); err != ErrConfig {
		t.Fatalf("unsupported layout: %v", err)
	}
	config = DefaultConfig()
	config.Entities = MillionEntities
	if err := config.Validate(); err != ErrConfig {
		t.Fatalf("default benchmark accepted a million entities: %v", err)
	}
	million, err := config.ForMillionEntityRun()
	if err != nil || million.Validate() != nil {
		t.Fatalf("explicit million-entity benchmark was rejected: %v", err)
	}
	payload, err := json.Marshal(million)
	if err != nil {
		t.Fatal(err)
	}
	var received Config
	if err := json.Unmarshal(payload, &received); err != nil || received.Validate() != ErrConfig {
		t.Fatalf("benchmark opt-in escaped into serialized input: %s, %v", payload, err)
	}
	config = DefaultConfig()
	config.Observers = MaxObservers + 1
	if _, err := Run(context.Background(), config); err != ErrConfig {
		t.Fatalf("unbounded observer count: %v", err)
	}
	config.Observers, config.AOIRadius = 1, 65
	if _, err := Run(context.Background(), config); err != ErrConfig {
		t.Fatalf("unbounded observer radius: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	report, err := Run(ctx, DefaultConfig())
	if err == nil || len(report.Phases) != 0 || time.Since(start) > time.Second {
		t.Fatalf("cancelled benchmark allocated fresh resources: %+v %v", report, err)
	}
}

func TestTenMillionFixtureOptInDoesNotEnableOrdinaryBenchmarks(t *testing.T) {
	config := DefaultConfig().WithSpatialObservation()
	config.Entities, config.Movers = TenMillionEntities, 0
	fixture, err := config.ForTenMillionGlobalFixture()
	if err != nil {
		t.Fatal(err)
	}
	bytes, err := json.Marshal(fixture)
	if err != nil {
		t.Fatal(err)
	}
	var received Config
	if err := json.Unmarshal(bytes, &received); err != nil || received.Validate() != ErrConfig {
		t.Fatalf("high-resource opt-in was accepted over JSON: %s, %v", bytes, err)
	}
	if _, err := Run(context.Background(), fixture); !errors.Is(err, ErrConfig) {
		t.Fatalf("multi-phase benchmark accepted the high-resource fixture: %v", err)
	}
}

func TestLoadObserverRadiusAgreesWithActualWorldCoordinates(t *testing.T) {
	ctx := context.Background()
	config := DefaultConfig()
	config.Observers = 1
	sample, err := createWorld(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	anchor, _ := sample.space.Snapshot(1)
	previous := 0
	for _, radius := range []int{8, 32, 64} {
		config.AOIRadius = radius
		group, err := openObservers(sample, config)
		if err != nil {
			t.Fatal(err)
		}
		observer := &group[0]
		frame, err := observer.cursor.Resync(observer.region, func(entity.View) bool { return true })
		if err != nil {
			closeObservers(group)
			t.Fatal(err)
		}
		var work ObserverWork
		if err := observer.checkFrame(frame, true, &work); err != nil {
			closeObservers(group)
			t.Fatal(err)
		}
		diagnostics, err := sample.space.InspectDiagnostics()
		if err != nil || diagnostics.OpenObservers != 1 {
			closeObservers(group)
			t.Fatalf("Runtime missed an active cursor: %+v %v", diagnostics, err)
		}
		closeObservers(group)
		diagnostics, err = sample.space.InspectDiagnostics()
		if err != nil || diagnostics.OpenObservers != 0 {
			t.Fatalf("Runtime retained a benchmark cursor: %+v %v", diagnostics, err)
		}
		matches := 0
		for id := 1; id <= config.Entities; id++ {
			state, _ := sample.space.Snapshot(foundation.EntityID(id))
			dx, dy := state.Position.X-anchor.Position.X, state.Position.Y-anchor.Position.Y
			if dx*dx+dy*dy <= float64(radius*radius) {
				matches++
			}
		}
		if work.Enters != matches || matches <= previous {
			t.Fatalf("radius %d yielded %d entries, brute-force expected %d", radius, work.Enters, matches)
		}
		t.Logf("radius %d delivered %d observed entities", radius, matches)
		previous = matches
	}
}

func TestLoadMeasuresRuntimeDebugObserverConfiguration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	config := DefaultConfig().WithObserverPhases()
	config.DurationMS, config.IntervalMS = 1200, 200
	report, err := Run(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Phases) != 5 {
		t.Fatalf("unexpected phases: %+v", report.Phases)
	}
	for _, phase := range report.Phases[:3] {
		if phase.DebugObserver != nil {
			t.Fatalf("unrequested Debug Observer on %s", phase.Mode)
		}
	}
	sampling := report.Phases[3]
	if sampling.Mode != RuntimeDebugObservation || sampling.DebugObserver == nil || sampling.DebugObserver.Samples < 3 ||
		sampling.DebugObserver.Updates != 0 || sampling.DebugObserver.Configuration != nil || sampling.ObservedEntities != nil {
		t.Fatalf("invalid phase for sampling: %+v", sampling)
	}
	changes := report.Phases[4]
	work := changes.DebugObserver
	if changes.Mode != RuntimeDebugConfiguration || work == nil || work.Updates < 2 ||
		work.Samples != work.Updates+1 || work.Enters == 0 || work.Leaves == 0 ||
		work.Reconciliation.Samples != work.Samples || work.Reconciliation.P95NS == 0 ||
		work.Configuration == nil || work.Configuration.Samples != work.Updates ||
		changes.TickSchedulingLag == nil || changes.TickSchedulingLag.Samples != changes.EngineTicks {
		t.Fatalf("invalid measurements for configuration: %+v, %+v", changes, work)
	}
	var output bytes.Buffer
	if err := report.WriteCSV(&output); err != nil {
		t.Fatal(err)
	}
	rows, err := csv.NewReader(&output).ReadAll()
	if err != nil || len(rows) != 6 {
		t.Fatalf("invalid machine-readable CSV: %v", err)
	}
	config.IntervalMS = config.DurationMS / 2
	if err := config.Validate(); !errors.Is(err, ErrConfig) {
		t.Fatalf("observer experiment accepted insufficient time for an override and reset: %v", err)
	}
}

func TestLoadMeasuresRealManagementScheduledDebugObserver(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	config := DefaultConfig().WithManagedObserverPhase()
	config.DurationMS, config.IntervalMS = 1200, 200
	report, err := Run(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Phases) != 4 || report.Phases[0].Mode != RuntimeOnly || report.Phases[0].DebugObserver != nil ||
		report.Phases[0].EngineTicks == 0 {
		t.Fatalf("managed observer baseline is missing or contains diagnostic work: %+v", report.Phases)
	}
	phase := report.Phases[3]
	work := phase.DebugObserver
	if phase.Mode != RuntimeManagedDebugObservation || work == nil || work.CadenceMS != 250 ||
		work.Samples < 2 || work.Samples != work.Reconciliation.Samples || work.Reconciliation.P95NS <= 0 ||
		work.Updates != 0 || phase.ManagementLatency != nil || phase.EngineTicks == 0 || phase.Process == nil {
		t.Fatalf("actual managed observer phase is incomplete: %+v %+v", phase, work)
	}
	var output bytes.Buffer
	if err := report.WriteCSV(&output); err != nil {
		t.Fatal(err)
	}
	rows, err := csv.NewReader(&output).ReadAll()
	if err != nil || len(rows) != 5 {
		t.Fatalf("invalid managed observer CSV: %v", err)
	}
	last := len(rows[0]) - 1
	if rows[0][last] != "debug_sampling_cadence_ms" || rows[1][last] != "" || rows[4][last] != "250" {
		t.Fatalf("CSV missing measured phase cadence: %+v", rows)
	}
}
