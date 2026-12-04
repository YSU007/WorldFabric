package load

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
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
