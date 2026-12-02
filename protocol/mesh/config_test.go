package mesh

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
)

func TestWorkerTickCatchupRequiresOneSimulationLane(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	config := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "node", Bounds: bounds}},
		Secret:      "peer", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
		WorkerTickCatchup: true,
	}
	for _, test := range []struct {
		name            string
		mode            simulation.Mode
		poll            time.Duration
		coalesce, valid bool
	}{
		{name: "default", valid: true},
		{name: "fixed", mode: simulation.FixedTick, valid: true},
		{name: "single hybrid", mode: simulation.Hybrid, valid: true},
		{name: "separate hybrid", mode: simulation.Hybrid, poll: time.Second},
		{name: "coalesced hybrid", mode: simulation.Hybrid, poll: time.Second, coalesce: true},
		{name: "event-only", mode: simulation.EventDriven},
	} {
		t.Run(test.name, func(t *testing.T) {
			checked := config
			checked.SimulationMode, checked.HybridEventInterval, checked.HybridCoalesceDue = test.mode, test.poll, test.coalesce
			encoded, err := json.Marshal(checked)
			if err != nil {
				t.Fatal(err)
			}
			var loaded Config
			if err := json.Unmarshal(encoded, &loaded); err != nil || !loaded.WorkerTickCatchup {
				t.Fatalf("worker_tick_catchup did not round trip: %s err=%v", encoded, err)
			}
			if _, err := loaded.Layout(); (err == nil) != test.valid {
				t.Fatalf("layout valid=%t error=%v", test.valid, err)
			}
		})
	}
}

func TestConfigHybridEventInterval(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	config := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "node", Bounds: bounds}},
		Secret:      "peer", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
	}
	for _, tc := range []struct {
		name     string
		mode     simulation.Mode
		interval time.Duration
		valid    bool
	}{
		{"legacy default", "", 0, true},
		{"legacy fixed", simulation.FixedTick, 0, true},
		{"legacy event", simulation.EventDriven, 0, true},
		{"legacy hybrid", simulation.Hybrid, 0, true},
		{"hybrid faster", simulation.Hybrid, time.Millisecond, true},
		{"hybrid equal", simulation.Hybrid, time.Second, true},
		{"hybrid slower", simulation.Hybrid, 2 * time.Second, true},
		{"hybrid negative", simulation.Hybrid, -time.Nanosecond, false},
		{"requires explicit mode", "", time.Second, false},
		{"rejects fixed", simulation.FixedTick, time.Second, false},
		{"rejects event", simulation.EventDriven, time.Second, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checked := config
			checked.SimulationMode, checked.HybridEventInterval = tc.mode, tc.interval
			if _, err := checked.Layout(); (err == nil) != tc.valid {
				t.Fatalf("layout valid=%t, error=%v", tc.valid, err)
			}
		})
	}

	t.Run("coalescing requires an independent event interval", func(t *testing.T) {
		checked := config
		checked.SimulationMode, checked.HybridCoalesceDue = simulation.Hybrid, true
		if _, err := checked.Layout(); err == nil {
			t.Fatal("coalescing was admitted with the legacy cadence")
		}
	})

	path := filepath.Join(t.TempDir(), "mesh.json")
	for _, tc := range []struct {
		interval time.Duration
		coalesce bool
	}{{0, false}, {250 * time.Millisecond, false}, {250 * time.Millisecond, true}} {
		config.SimulationMode = simulation.Hybrid
		config.HybridEventInterval, config.HybridCoalesceDue = tc.interval, tc.coalesce
		data, err := json.Marshal(config)
		if err != nil {
			t.Fatal(err)
		}
		var wire map[string]json.RawMessage
		if err := json.Unmarshal(data, &wire); err != nil {
			t.Fatal(err)
		}
		if raw, present := wire["hybrid_event_interval"]; present != (tc.interval != 0) ||
			(present && string(raw) != fmt.Sprint(tc.interval.Nanoseconds())) {
			t.Fatalf("wire interval=%s present=%t for %s", raw, present, tc.interval)
		}
		if raw, present := wire["hybrid_coalesce_due"]; present != tc.coalesce || (present && string(raw) != "true") {
			t.Fatalf("wire coalescing=%s present=%t, expected enabled=%t", raw, present, tc.coalesce)
		}
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		loaded, err := LoadConfig(path)
		if err != nil || loaded.HybridEventInterval != tc.interval ||
			loaded.HybridCoalesceDue != tc.coalesce || len(loaded.StoreEndpoints) != 0 {
			t.Fatalf("config without store endpoints: interval=%s coalescing=%t endpoints=%v error=%v",
				loaded.HybridEventInterval, loaded.HybridCoalesceDue, loaded.StoreEndpoints, err)
		}
	}
}

func TestConfigCellCadences(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	config := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "node", Bounds: bounds}},
		Secret:      "peer", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
	}
	t.Run("optional full overrides in nanoseconds", func(t *testing.T) {
		empty := config
		empty.CellCadences = map[foundation.CellID]CellCadence{}
		for _, absent := range []Config{config, empty} {
			data, err := json.Marshal(absent)
			if err != nil || strings.Contains(string(data), `"cell_cadences"`) {
				t.Fatalf("absent Cell cadences changed the legacy wire config: %s, %v", data, err)
			}
		}
		checked := config
		checked.SimulationMode = simulation.Hybrid
		checked.HybridEventInterval = 250 * time.Millisecond
		const future foundation.CellID = "future/东区"
		checked.CellCadences = map[foundation.CellID]CellCadence{
			"cell": {TickInterval: 20 * time.Millisecond},
			future: {TickInterval: 40 * time.Millisecond, HybridEventInterval: 3 * time.Millisecond},
		}
		data, err := json.Marshal(checked)
		if err != nil {
			t.Fatal(err)
		}
		var wire struct {
			Cadences map[foundation.CellID]map[string]int64 `json:"cell_cadences"`
		}
		if err := json.Unmarshal(data, &wire); err != nil {
			t.Fatal(err)
		}
		combined, independent := wire.Cadences["cell"], wire.Cadences[future]
		if len(combined) != 1 || combined["tick_interval"] != 20_000_000 || len(independent) != 2 ||
			independent["tick_interval"] != 40_000_000 || independent["hybrid_event_interval"] != 3_000_000 {
			t.Fatalf("wrong Cell cadence wire fields or duration units: %+v", wire.Cadences)
		}
		path := filepath.Join(t.TempDir(), "mesh.json")
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		loaded, err := LoadConfig(path)
		if err != nil {
			t.Fatal(err)
		}
		fallback := CellCadence{TickInterval: time.Second, HybridEventInterval: 250 * time.Millisecond}
		if loaded.CadenceFor("cell") != checked.CellCadences["cell"] || loaded.CadenceFor(future) != checked.CellCadences[future] ||
			loaded.CadenceFor("unconfigured") != fallback || config.CadenceFor("cell") != (CellCadence{TickInterval: time.Second}) {
			t.Fatalf("incorrect effective Cell cadences: %+v fallback=%+v", loaded.CellCadences, loaded.CadenceFor("unconfigured"))
		}
	})

	t.Run("validation", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			mode      simulation.Mode
			defaultAt time.Duration
			cell      foundation.CellID
			cadence   CellCadence
			coalesce  bool
			catchup   bool
			valid     bool
		}{
			{name: "future Cell in fixed mode", mode: simulation.FixedTick, cell: "future", cadence: CellCadence{TickInterval: time.Millisecond}, valid: true},
			{name: "event-only override", mode: simulation.EventDriven, cell: "cell", cadence: CellCadence{TickInterval: time.Millisecond}, valid: true},
			{name: "missing Tick", cell: "cell"},
			{name: "negative Tick", cell: "cell", cadence: CellCadence{TickInterval: -time.Millisecond}},
			{name: "negative event", mode: simulation.Hybrid, cell: "cell", cadence: CellCadence{time.Second, -time.Millisecond}},
			{name: "event requires explicit Hybrid", cell: "cell", cadence: CellCadence{time.Second, time.Millisecond}},
			{name: "event is invalid in FixedTick", mode: simulation.FixedTick, cell: "cell", cadence: CellCadence{time.Second, time.Millisecond}},
			{name: "event is invalid in EventDriven", mode: simulation.EventDriven, cell: "cell", cadence: CellCadence{time.Second, time.Millisecond}},
			{name: "coalescing rejects combined Cell", mode: simulation.Hybrid, defaultAt: time.Second, cell: "future", cadence: CellCadence{TickInterval: time.Second}, coalesce: true},
			{name: "coalescing rejects combined defaults", mode: simulation.Hybrid, cell: "cell", cadence: CellCadence{time.Second, time.Millisecond}, coalesce: true},
			{name: "coalescing accepts separate periods", mode: simulation.Hybrid, defaultAt: time.Second, cell: "cell", cadence: CellCadence{time.Second, time.Millisecond}, coalesce: true, valid: true},
			{name: "catch up rejects separate event for future Cell", mode: simulation.Hybrid, cell: "future", cadence: CellCadence{time.Second, time.Millisecond}, catchup: true},
			{name: "catch up accepts combined Cell", mode: simulation.Hybrid, cell: "cell", cadence: CellCadence{TickInterval: time.Millisecond}, catchup: true, valid: true},
			{name: "empty Cell ID", cadence: CellCadence{TickInterval: time.Second}},
			{name: "invalid UTF-8 Cell ID", cell: foundation.CellID("bad\xff"), cadence: CellCadence{TickInterval: time.Second}},
			{name: "overlength Cell ID", cell: foundation.CellID(strings.Repeat("a", 257)), cadence: CellCadence{TickInterval: time.Second}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				checked := config
				checked.SimulationMode, checked.HybridEventInterval = tc.mode, tc.defaultAt
				checked.HybridCoalesceDue, checked.WorkerTickCatchup = tc.coalesce, tc.catchup
				checked.CellCadences = map[foundation.CellID]CellCadence{tc.cell: tc.cadence}
				if _, err := checked.Layout(); (err == nil) != tc.valid {
					t.Fatalf("layout valid=%t, error=%v", tc.valid, err)
				}
			})
		}
	})
}

func TestConfigEventWorkMarkerDeltaRequiresRevisionedEventMode(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	config := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "node", Bounds: bounds}},
		Secret:      "peer", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
		EventWorkMarkerDelta: true,
	}
	config.SimulationMode = simulation.EventDriven
	if _, err := config.Layout(); err == nil {
		t.Fatal("accepted marker delta outside the revisioned index")
	}
	config.ScopedWorkIndex, config.RevisionedWorkIndex = true, true
	if _, err := config.Layout(); err != nil {
		t.Fatal(err)
	}
	config.SimulationMode = simulation.Hybrid
	if _, err := config.Layout(); err == nil {
		t.Fatal("accepted the event-only marker delta in a motion-capable mode")
	}
	config.SimulationMode = simulation.EventDriven
	config.EventWorkMarkerDelta, config.EventWorkMarkerDepartures = false, true
	if _, err := config.Layout(); err == nil {
		t.Fatal("accepted exact departure probes outside the event marker delta")
	}
	config.EventWorkMarkerDepartures, config.EventTimerWorkCache = false, true
	if _, err := config.Layout(); err == nil {
		t.Fatal("accepted timer work cache outside the event marker delta")
	}
	config.EventWorkMarkerWatch = true
	if _, err := config.Layout(); err == nil {
		t.Fatal("accepted Watch inventory outside the event marker delta")
	}
	config.EventWorkMarkerDelta, config.EventWorkMarkerDepartures = true, true
	if _, err := config.Layout(); err != nil {
		t.Fatal(err)
	}
	config.EventSettledWorkCache = true
	config.EventTimerWorkCache = false
	if _, err := config.Layout(); err == nil {
		t.Fatal("accepted settled work cache without timer cache")
	}
	config.EventTimerWorkCache = true
	if _, err := config.Layout(); err != nil {
		t.Fatal(err)
	}
}

func TestConfigEventDeadlineIndexRequiresSettledEventCache(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	config := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "node", Bounds: bounds}},
		Secret:      "peer", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
		SimulationMode:  simulation.EventDriven,
		ScopedWorkIndex: true, RevisionedWorkIndex: true,
		EventTimerWorkCache: true, EventWorkMarkerDelta: true, EventDeadlineWorkIndex: true,
	}
	if _, err := config.Layout(); err == nil {
		t.Fatal("accepted deadline indexing without the settled work cache")
	}
	config.EventSettledWorkCache, config.EventWorkMarkerWatch = true, true
	if _, err := config.Layout(); err != nil {
		t.Fatal(err)
	}
	config.EventDeadlinePagedProjection, config.WorkerTickCatchup = true, true
	raw, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "mesh.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadConfig(path)
	if err != nil || !loaded.WorkerTickCatchup || len(loaded.StoreEndpoints) != 0 {
		t.Fatalf("event catch-up config should allow a later -store override: %+v, %v", loaded, err)
	}
	config.DurableSparseProjection = true
	if _, err := config.Layout(); err == nil || !strings.Contains(err.Error(), "durable_sparse_projection") {
		t.Fatalf("mixed projection strategies admitted: %v", err)
	}
	config.DurableSparseProjection = false
	config.EventDeadlineWorkIndex = false
	if _, err := config.Layout(); err == nil || !strings.Contains(err.Error(), "worker_tick_catchup") {
		t.Fatalf("catch-up without the V5 deadline index: %v", err)
	}
	config.WorkerTickCatchup = false
	if _, err := config.Layout(); err == nil || !strings.Contains(err.Error(), "event_deadline_paged_projection") {
		t.Fatalf("paged projection without the V5 deadline index: %v", err)
	}
	config.EventDeadlineWorkIndex = true
	if _, err := config.Layout(); err != nil {
		t.Fatal(err)
	}
	config.SimulationMode = simulation.Hybrid
	if _, err := config.Layout(); err == nil {
		t.Fatal("accepted deadline indexing in a motion-capable simulation")
	}
}

func TestConfigDurableEventTimerTransferIsExplicitAndEventOnly(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	config := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "node", Bounds: bounds}},
		Secret:      "peer", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
	}
	for _, mode := range []simulation.Mode{"", simulation.FixedTick, simulation.Hybrid, simulation.EventDriven} {
		config.SimulationMode = mode
		for _, enabled := range []bool{false, true} {
			config.DurableEventTimerTransfer = enabled
			if _, err := config.Layout(); (err == nil) != (!enabled || mode == simulation.EventDriven) {
				t.Fatalf("mode=%q enabled=%t error=%v", mode, enabled, err)
			}
			data, err := json.Marshal(config)
			if err != nil {
				t.Fatal(err)
			}
			var wire map[string]json.RawMessage
			if err := json.Unmarshal(data, &wire); err != nil {
				t.Fatal(err)
			}
			if raw, ok := wire["durable_event_timer_transfer"]; ok != enabled || (ok && string(raw) != "true") {
				t.Fatalf("mode=%q enabled=%t wire field=%s", mode, enabled, raw)
			}
		}
	}
	config.SimulationMode = simulation.EventDriven
	for _, transfer := range []bool{false, true} {
		config.DurableEventTimerTransfer = transfer
		config.DurableEventTimerActivation = true
		if _, err := config.Layout(); (err == nil) != transfer {
			t.Fatalf("activation with transfer=%t: %v", transfer, err)
		}
	}
}

func TestConfigDurableEventTimerTargetFinalizeRequiresV5(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	config := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "node", Bounds: bounds}},
		Secret:      "peer", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
		SimulationMode: simulation.EventDriven, ScopedWorkIndex: true, RevisionedWorkIndex: true,
		EventWorkMarkerDelta: true, EventTimerWorkCache: true, EventSettledWorkCache: true,
		DurableEventTimerTargetFinalize: true,
	}
	for _, deadline := range []bool{false, true} {
		config.EventDeadlineWorkIndex = deadline
		for _, transfer := range []bool{false, true} {
			config.DurableEventTimerTransfer = transfer
			if _, err := config.Layout(); (err == nil) != (deadline && transfer) {
				t.Fatalf("deadline=%t transfer=%t error=%v", deadline, transfer, err)
			}
		}
	}
	config.DurableEventTimerTargetFinalize = false
	config.DurableEventTimerTopologyHint = true
	if _, err := config.Layout(); err == nil || !strings.Contains(err.Error(), "durable_event_timer_topology_hint") {
		t.Fatalf("topology hint without target finalize: %v", err)
	}
	config.DurableEventTimerTargetFinalize = true
	if _, err := config.Layout(); err != nil {
		t.Fatal(err)
	}
}

func TestConfigBoundsRevisionedCacheRows(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	config := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "node", Bounds: bounds}},
		Secret:      "peer", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
	}
	for _, tc := range []struct {
		rows       int
		revisioned bool
		valid      bool
	}{
		{0, false, true}, {1, false, false}, {-1, true, false}, {0, true, true},
		{1, true, true}, {16_384, true, true}, {16_385, true, true}, {32_769, true, true},
		{65_536, true, true}, {131_072, false, false}, {131_072, true, true}, {131_073, true, false},
	} {
		checked := config
		checked.ScopedWorkIndex, checked.RevisionedWorkIndex = tc.revisioned, tc.revisioned
		checked.WorkCacheRows = tc.rows
		if _, err := checked.Layout(); (err == nil) != tc.valid {
			t.Errorf("rows=%d revisioned=%t: expected valid=%t, error=%v", tc.rows, tc.revisioned, tc.valid, err)
		}
	}
}

func TestConfigBoundsDurableTickParallelism(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	config := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "node", Bounds: bounds}},
		Secret:      "peer", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
	}
	for _, tc := range []struct {
		value int
		valid bool
	}{{-1, false}, {0, true}, {1, true}, {32, true}, {33, false}} {
		t.Run(fmt.Sprint(tc.value), func(t *testing.T) {
			checked := config
			checked.DurableTickParallelism = tc.value
			if _, err := checked.Layout(); (err == nil) != tc.valid {
				t.Fatalf("expected valid=%t, error=%v", tc.valid, err)
			}
		})
	}
}

func TestConfigBoundsReplicaQueryParallelism(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	config := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "node", Bounds: bounds}},
		Secret:      "peer", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
	}
	for _, test := range []struct {
		parallelism int
		valid       bool
	}{{-1, false}, {0, true}, {1, true}, {16, true}, {17, false}} {
		config.ReplicaQueryParallelism = test.parallelism
		if _, err := config.Layout(); (err == nil) != test.valid {
			t.Errorf("parallelism=%d valid=%t error=%v", test.parallelism, test.valid, err)
		}
	}
}

func TestConfigBoundsDurableMotionBatchSize(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	config := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "node", Bounds: bounds}},
		Secret:      "peer", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
	}
	for _, tc := range []struct {
		value, effective int
	}{
		{-1, 0}, {0, 64}, {63, 0}, {64, 64}, {80, 80}, {94, 94}, {95, 0},
	} {
		t.Run(fmt.Sprint(tc.value), func(t *testing.T) {
			config.DurableMotionBatchSize = tc.value
			if _, err := config.Layout(); (err == nil) != (tc.effective != 0) {
				t.Fatalf("effective limit should be %d, validation error = %v", tc.effective, err)
			}
			if tc.effective != 0 && config.MotionBatchSize() != tc.effective {
				t.Fatalf("effective limit %d, want %d", config.MotionBatchSize(), tc.effective)
			}
		})
	}
}

func TestTargetCommitRequiresDurableHandoffBatch(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	config := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "node", Bounds: bounds}},
		Secret:      "peer", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
		DurableTargetCommit: true,
	}
	if _, err := config.Layout(); err == nil {
		t.Fatal("target commit was admitted without durable batching")
	}
	config.DurableHandoffBatch = true
	if _, err := config.Layout(); err != nil {
		t.Fatal(err)
	}
}

func TestFusedWorkTickReadRequiresRevisionedWorkIndex(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	config := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "node", Bounds: bounds}},
		Secret:      "peer", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
		ScopedWorkIndex: true, FusedWorkTickRead: true,
	}
	if _, err := config.Layout(); err == nil {
		t.Fatal("fused work read was admitted without the revisioned work index")
	}
	config.RevisionedWorkIndex = true
	if _, err := config.Layout(); err != nil {
		t.Fatal(err)
	}

	config.RevisionHintedWorkRead = true
	config.FusedWorkTickRead = false
	if _, err := config.Layout(); err == nil {
		t.Fatal("revision hints were admitted without fused work reads")
	}
	config.FusedWorkTickRead = true
	if _, err := config.Layout(); err != nil {
		t.Fatal(err)
	}
	config.StickyMotionMarkerDelta = true
	if _, err := config.Layout(); err == nil {
		t.Fatal("motion marker delta was admitted without sticky authority")
	}
	config.DurableStickyOwnership = true
	if _, err := config.Layout(); err != nil {
		t.Fatalf("sticky motion marker delta: %v", err)
	}
	config.SimulationMode = simulation.EventDriven
	if _, err := config.Layout(); err == nil {
		t.Fatal("motion marker delta admitted EventDriven simulation")
	}
	config.SimulationMode = simulation.Hybrid
	config.RevisionHintedWorkRead = false
	if _, err := config.Layout(); err == nil {
		t.Fatal("motion marker delta was admitted without revision-hinted reads")
	}
	config.RevisionHintedWorkRead = true
	config.StickyMotionMarkerPrefetch = true
	config.StickyMotionMarkerWatch = true
	if _, err := config.Layout(); err != nil {
		t.Fatalf("sticky motion marker prefetch and watch: %v", err)
	}
	config.StickyMotionMarkerPrefetch = false
	config.StickyMotionMarkerDelta = false
	if _, err := config.Layout(); err == nil {
		t.Fatal("motion marker watch was admitted without identified marker delta")
	}
	config.StickyMotionMarkerWatch = false
	config.StickyMotionMarkerPrefetch = true
	if _, err := config.Layout(); err == nil {
		t.Fatal("motion marker prefetch was admitted without identified marker delta")
	}
}

func TestBalanceFailoverRequiresAutomaticBalanceAndMemberLeases(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	config := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "node", Bounds: bounds}},
		Secret:      "peer", ClientToken: "client", AdminToken: "admin", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
		BalanceFailover: true,
	}
	if _, err := config.Layout(); err == nil {
		t.Fatal("balance failover was admitted without an automatic balance interval")
	}
	config.BalanceLeader = "node"
	config.BalanceInterval = time.Second
	if _, err := config.Layout(); err == nil {
		t.Fatal("balance failover was admitted without member leases")
	}
	config.MemberLeaseTTL = 3 * time.Second
	if _, err := config.Layout(); err != nil {
		t.Fatal(err)
	}
}

func TestStickyStandbyConfigKeepsFixedLayout(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	config := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "primary", Bounds: bounds}},
		Secret:      "peer", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
		DurableStickyOwnership: true,
	}
	if _, err := config.Layout(); err != nil {
		t.Fatalf("legacy fixed sticky configuration: %v", err)
	}
	config.Standby = []Standby{{Cell: "cell", Node: "spare"}}
	if _, err := config.Layout(); err == nil {
		t.Fatal("sticky standby without a lease was admitted")
	}
	config.MemberLeaseTTL = 3 * time.Second
	if _, err := config.Layout(); err != nil {
		t.Fatalf("leased fixed same-Cell standby: %v", err)
	}
	config.Standby[0].Cell = "unknown"
	if _, err := config.Layout(); err == nil {
		t.Fatal("sticky standby with an unknown primary Cell was admitted")
	}
	config.DurableStickyOwnership = false
	config.MemberLeaseTTL = 0
	if _, err := config.Layout(); err != nil {
		t.Fatalf("default standby configuration changed: %v", err)
	}
}

func TestStickyGeometryConfigRequiresItsOwnExplicitMode(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	config := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "primary", Bounds: bounds}},
		Secret:      "peer", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
		DurableStickyGeometry: true,
	}
	if _, err := config.Layout(); err == nil {
		t.Fatal("boundary editing was enabled without sticky ownership")
	}
	config.DurableStickyOwnership = true
	if _, err := config.Layout(); err != nil {
		t.Fatalf("explicit sticky geometry configuration: %v", err)
	}
	config.MemberLeaseTTL = 3 * time.Second
	config.Standby = []Standby{{Cell: "cell", Node: "spare"}}
	if _, err := config.Layout(); err != nil {
		t.Fatalf("joint fixed-geometry editing and leased standby configuration: %v", err)
	}
	config.MemberLeaseTTL = 0
	if _, err := config.Layout(); err == nil {
		t.Fatal("joint mode accepted an unleased standby")
	}
	config.MemberLeaseTTL = 3 * time.Second
	config.DurableStickyGeometry = false
	if _, err := config.Layout(); err != nil {
		t.Fatalf("sticky standby configuration changed: %v", err)
	}
}

func TestStickyMotionPagesConfigModes(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	base := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "primary", Bounds: bounds}},
		Secret:      "peer", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
		DurableStickyOwnership: true, ScopedWorkIndex: true, StickyMotionPages: true,
	}
	for _, mode := range []simulation.Mode{"", simulation.FixedTick, simulation.Hybrid} {
		name := string(mode)
		if name == "" {
			name = "default"
		}
		t.Run("accept/"+name, func(t *testing.T) {
			for _, revised := range []bool{false, true} {
				config := base
				config.SimulationMode, config.RevisionedWorkIndex = mode, revised
				config.DurableMotionAckVelocity = revised
				if mode == simulation.Hybrid {
					config.HybridEventInterval = time.Millisecond
					config.HybridCoalesceDue = true
				}
				// Config files can omit endpoints supplied by worldd -store.
				if _, err := config.Layout(); err != nil {
					t.Fatalf("compact mode %q with revisioned_work_index=%t: %v", mode, revised, err)
				}
			}
		})
	}
	markerDelta := base
	markerDelta.StickyMotionMarkerDelta = true
	if _, err := markerDelta.Layout(); err == nil {
		t.Fatal("compact marker delta without a revisioned index was accepted")
	}
	markerDelta.RevisionedWorkIndex = true
	if _, err := markerDelta.Layout(); err != nil {
		t.Fatalf("compact marker delta required fused reads or revision hints: %v", err)
	}
	hinted := markerDelta
	hinted.StickyMotionBaseHints = true
	if _, err := hinted.Layout(); err != nil {
		t.Fatalf("compact physical base hints rejected a revisioned marker delta: %v", err)
	}
	fused := hinted
	fused.StickyMotionCompactReadFusion = true
	if _, err := fused.Layout(); err != nil {
		t.Fatalf("compact read fusion rejected valid compact base hints: %v", err)
	}
	fused.StickyMotionBaseHints = false
	if _, err := fused.Layout(); err == nil {
		t.Fatal("compact read fusion accepted with compact base hints disabled")
	}
	guarded := hinted
	guarded.StickyMotionPageGuards = true
	if _, err := guarded.Layout(); err != nil {
		t.Fatalf("page guards rejected valid compact topology: %v", err)
	}
	wireV2 := guarded
	wireV2.StickyMotionPageWireV2 = true
	if _, err := wireV2.Layout(); err != nil {
		t.Fatalf("wire v2 rejected guarded compact topology: %v", err)
	}
	prune := guarded
	prune.StickyMotionGuardedOverlayPrune = true
	if _, err := prune.Layout(); err == nil {
		t.Fatal("overlay pruning accepted without wire v2")
	}
	prune.StickyMotionPageWireV2 = true
	if _, err := prune.Layout(); err != nil {
		t.Fatalf("overlay pruning rejected guarded V2 pages: %v", err)
	}
	cold := wireV2
	cold.StickyMotionColdVelocityBatch = true
	if _, err := cold.Layout(); err == nil {
		t.Fatal("cold guarded velocity accepted without the Tick queue")
	}
	cold.StickyMotionTickVelocity = true
	if _, err := cold.Layout(); err != nil {
		t.Fatalf("cold guarded velocity rejected with the V2 Tick queue: %v", err)
	}
	cold.StickyMotionPageWireV2 = false
	if _, err := cold.Layout(); err == nil {
		t.Fatal("cold guarded velocity accepted without V2 pages")
	}
	large := guarded
	large.StickyMotionLargePageGuardBatch = true
	if _, err := large.Layout(); err == nil {
		t.Fatal("large guarded motion accepted without wire v2")
	}
	large.StickyMotionPageWireV2 = true
	if _, err := large.Layout(); err != nil {
		t.Fatalf("large guarded motion rejected on wire v2: %v", err)
	}
	opt := wireV2
	opt.StickyMotionGuardedStopBatch = true
	if _, err := opt.Layout(); err == nil {
		t.Fatal("guarded stops accepted without large V2 batches")
	}
	opt.StickyMotionLargePageGuardBatch = true
	if _, err := opt.Layout(); err != nil {
		t.Fatalf("guarded stops rejected on large V2 batches: %v", err)
	}
	opt.StickyMotionGuardedVelocityPrecheck = true
	if _, err := opt.Layout(); err == nil {
		t.Fatal("velocity precheck accepted without Tick velocity")
	}
	opt.StickyMotionTickVelocity = true
	if _, err := opt.Layout(); err != nil {
		t.Fatalf("velocity precheck rejected with Tick velocity: %v", err)
	}
	opt.StickyMotionGuardedVelocityPlanReuse = true
	if _, err := opt.Layout(); err != nil {
		t.Fatalf("velocity plan reuse rejected with precheck: %v", err)
	}
	opt.StickyMotionGuardedVelocityPrecheck = false
	if _, err := opt.Layout(); err == nil {
		t.Fatal("velocity plan reuse accepted without precheck")
	}
	wide := wireV2
	wide.StickyMotionWidePages = true
	if _, err := wide.Layout(); err == nil {
		t.Fatal("wide motion accepted without large guarded batches")
	}
	wide.StickyMotionLargePageGuardBatch = true
	if _, err := wide.Layout(); err != nil {
		t.Fatalf("wide guarded motion rejected on wire v2: %v", err)
	}
	if wide.TickVelocityLimit() != DefaultTickVelocityLimit {
		t.Fatal("wide pages changed the default velocity admission limit")
	}
	sampled := large
	sampled.StickyMotionSampledPageGuardBudget = true
	if _, err := sampled.Layout(); err == nil {
		t.Fatal("sampled page budgets accepted without wide pages")
	}
	sampled.StickyMotionWidePages = true
	if _, err := sampled.Layout(); err != nil {
		t.Fatalf("sampled budget rejected on wide V2 pages: %v", err)
	}
	for _, limit := range []int{WideTickVelocityLimit, ExtendedWideTickVelocityLimit} {
		increased := wide
		increased.StickyMotionTickVelocityLimit = limit
		if _, err := increased.Layout(); err == nil {
			t.Fatalf("velocity admission %d accepted without the Tick queue", limit)
		}
		increased.StickyMotionTickVelocity = true
		if _, err := increased.Layout(); err != nil || increased.TickVelocityLimit() != limit {
			t.Fatalf("velocity admission %d rejected for wide V2 with the queue: %v", limit, err)
		}
		increased.StickyMotionWidePages = false
		if _, err := increased.Layout(); err == nil {
			t.Fatalf("velocity admission %d accepted with narrow V2 pages", limit)
		}
	}
	for _, limit := range []int{-1, DefaultTickVelocityLimit, WideTickVelocityLimit + 1, ExtendedWideTickVelocityLimit + 1} {
		invalid := wide
		invalid.StickyMotionTickVelocity = true
		invalid.StickyMotionTickVelocityLimit = limit
		if _, err := invalid.Layout(); err == nil {
			t.Fatalf("unsupported explicit admission limit %d was accepted", limit)
		}
	}
	cohorts := wide
	cohorts.StickyMotionTickVelocity = true
	cohorts.StickyMotionTickVelocityLimit = ExtendedWideTickVelocityLimit
	cohorts.StickyMotionTickVelocityCohorts = true
	if _, err := cohorts.Layout(); err == nil {
		t.Fatal("cohort admission accepted without guarded stops and cold starts")
	}
	cohorts.StickyMotionGuardedStopBatch = true
	cohorts.StickyMotionColdVelocityBatch = true
	if _, err := cohorts.Layout(); err != nil || cohorts.TickVelocityLimit() != ExtendedWideTickVelocityLimit ||
		cohorts.TickVelocityAdmissionLimit() != CohortTickVelocityLimit {
		t.Fatalf("cohort admission did not retain the original guard limit: %v", err)
	}
	stamped := large
	stamped.StickyMotionRosterStamp = true
	if _, err := stamped.Layout(); err == nil {
		t.Fatal("roster stamp admitted a namespace without wide motion pages")
	}
	sharded := wide
	sharded.StickyMotionShardedColdRoster = true
	if _, err := sharded.Layout(); err == nil {
		t.Fatal("sharded cache accepted a namespace without roster stamps")
	}
	sharded.StickyMotionRosterStamp = true
	if _, err := sharded.Layout(); err != nil {
		t.Fatalf("sharded cache rejected wide guarded motion with roster stamps: %v", err)
	}
	coldReuse := sharded
	coldReuse.StickyMotionGuardReuse = true
	coldReuse.StickyMotionScalarColdInventory = true
	coldReuse.StickyMotionStampedColdReuse = true
	if _, err := coldReuse.Layout(); err == nil {
		t.Fatal("stamped cold reuse accepted without sparse projection")
	}
	coldReuse.DurableSparseProjection = true
	if _, err := coldReuse.Layout(); err != nil {
		t.Fatalf("stamped cold reuse rejected the scoped sparse projection: %v", err)
	}
	coldReuse.StickyMotionStampedScopeReuse = true
	if _, err := coldReuse.Layout(); err != nil {
		t.Fatalf("stamped scope reuse rejected the proved cold layout: %v", err)
	}
	coldReuse.StickyMotionStampedColdReuse = false
	if _, err := coldReuse.Layout(); err == nil {
		t.Fatal("stamped scope reuse accepted without stamped cold reuse")
	}
	wide.StickyMotionRosterStamp = true
	if _, err := wide.Layout(); err != nil {
		t.Fatalf("roster stamps rejected wide guarded motion: %v", err)
	}
	compactReceipts := wide
	compactReceipts.StickyMotionCompactVelocityReceipts = true
	if _, err := compactReceipts.Layout(); err == nil {
		t.Fatal("compact velocity receipts accepted a disabled Tick velocity queue")
	}
	compactReceipts.StickyMotionTickVelocity = true
	if _, err := compactReceipts.Layout(); err != nil {
		t.Fatalf("compact velocity receipts rejected a stamped wide layout: %v", err)
	}
	lossless := compactReceipts
	lossless.StickyMotionLosslessPages = true
	if _, err := lossless.Layout(); err != nil {
		t.Fatalf("lossless pages rejected compact velocity receipts: %v", err)
	}
	lossless.StickyMotionCompactVelocityReceipts = false
	if _, err := lossless.Layout(); err == nil {
		t.Fatal("lossless pages accepted a namespace without compact velocity receipts")
	}
	compactReceipts.StickyMotionRosterStamp = false
	if _, err := compactReceipts.Layout(); err == nil {
		t.Fatal("compact velocity receipts accepted an unpinned receipt format")
	}
	coldRebase := wide
	coldRebase.StickyMotionColdGuardRebase = true
	for _, prerequisite := range []*bool{&coldRebase.StickyMotionTickVelocity, &coldRebase.StickyMotionColdVelocityBatch,
		&coldRebase.StickyMotionGuardReuse, &coldRebase.StickyMotionGuardReuseRebase, &coldRebase.StickyMotionAckRosterStamp} {
		if _, err := coldRebase.Layout(); err == nil {
			t.Fatal("cold guard rebase accepted missing prerequisites")
		}
		*prerequisite = true
	}
	if _, err := coldRebase.Layout(); err != nil {
		t.Fatalf("cold guard rebase rejected the guarded ACK lane: %v", err)
	}
	coldStop := coldRebase
	coldStop.StickyMotionColdStopProof = true
	if _, err := coldStop.Layout(); err == nil {
		t.Fatal("cold Stop proof accepted missing guarded stops")
	}
	coldStop.StickyMotionLargePageGuardBatch = true
	coldStop.StickyMotionGuardedStopBatch = true
	if _, err := coldStop.Layout(); err != nil {
		t.Fatalf("cold Stop proof rejected guarded stops: %v", err)
	}

	anchoredWatch := wide
	anchoredWatch.StickyMotionRosterWatchFloor = true
	if _, err := anchoredWatch.Layout(); err == nil {
		t.Fatal("roster watch floor accepted without the marker watch")
	}
	anchoredWatch.StickyMotionMarkerWatch = true
	if _, err := anchoredWatch.Layout(); err != nil {
		t.Fatalf("roster watch floor rejected stamped watch: %v", err)
	}
	anchoredWatch.StickyMotionRosterStamp = false
	if _, err := anchoredWatch.Layout(); err == nil {
		t.Fatal("roster watch floor accepted without a stamped namespace")
	}
	wide.Standby = []Standby{{Cell: "cell", Node: "spare"}}
	wide.MemberLeaseTTL = 3 * time.Second
	if _, err := wide.Layout(); err != nil {
		t.Fatalf("wide guarded motion rejected a leased same-Cell standby: %v", err)
	}
	wireV2.Standby = []Standby{{Cell: "cell", Node: "spare"}}
	if _, err := wireV2.Layout(); err == nil {
		t.Fatal("guarded wire v2 admitted standby without member leases")
	}
	wireV2.MemberLeaseTTL = 3 * time.Second
	if _, err := wireV2.Layout(); err != nil {
		t.Fatalf("wire v2 rejected a leased same-Cell standby: %v", err)
	}
	wireV2.StickyMotionPageGuards = false
	if _, err := wireV2.Layout(); err == nil {
		t.Fatal("wire v2 accepted without guarded compact topology")
	}
	boundedWait := guarded
	boundedWait.StickyMotionTickVelocityMaxWait = 30 * time.Millisecond
	if _, err := boundedWait.Layout(); err == nil {
		t.Fatal("bounded velocity wait accepted without Tick velocity")
	}
	boundedWait.StickyMotionTickVelocity = true
	if _, err := boundedWait.Layout(); err != nil {
		t.Fatalf("bounded velocity wait was rejected: %v", err)
	}
	boundedWait.StickyMotionTickVelocityMaxWait = -time.Nanosecond
	if _, err := boundedWait.Layout(); err == nil {
		t.Fatal("negative velocity wait was accepted")
	}
	rebase := guarded
	rebase.StickyMotionGuardReuseRebase = true
	if _, err := rebase.Layout(); err == nil {
		t.Fatal("cached base rebase accepted without reuse and in-Tick input")
	}
	rebase.StickyMotionGuardReuse = true
	if _, err := rebase.Layout(); err == nil {
		t.Fatal("cached base rebase accepted without in-Tick input")
	}
	rebase.StickyMotionTickVelocity = true
	if _, err := rebase.Layout(); err != nil {
		t.Fatalf("cached base rebase rejected guarded reuse and in-Tick input: %v", err)
	}
	rebase.StickyMotionGuardReuse = false
	if _, err := rebase.Layout(); err == nil {
		t.Fatal("cached base rebase accepted without guarded reuse")
	}
	scalarCold := guarded
	scalarCold.StickyMotionScalarColdInventory = true
	scalarCold.StickyMotionGuardReuse = true
	if _, err := scalarCold.Layout(); err == nil {
		t.Fatal("scalar cold inventory accepted without wire v2")
	}
	scalarCold.StickyMotionPageWireV2 = true
	if _, err := scalarCold.Layout(); err != nil {
		t.Fatalf("scalar cold inventory rejected guarded wire v2: %v", err)
	}
	scalarCold.StickyMotionGuardReuse = false
	if _, err := scalarCold.Layout(); err == nil {
		t.Fatal("scalar cold inventory accepted without guarded reuse")
	}
	for name, change := range map[string]func(*Config){
		"pages":   func(c *Config) { c.StickyMotionPages = false },
		"markers": func(c *Config) { c.StickyMotionMarkerDelta = false },
		"standby": func(c *Config) {
			c.Standby = []Standby{{Cell: "cell", Node: "spare"}}
			c.MemberLeaseTTL = 3 * time.Second
		},
		"fusion":  func(c *Config) { c.StickyMotionCompactReadFusion = true },
		"prelock": func(c *Config) { c.StickyMotionPrelockRead = true },
	} {
		t.Run("page-guards/reject/"+name, func(t *testing.T) {
			config := guarded
			change(&config)
			if _, err := config.Layout(); err == nil {
				t.Fatal("incompatible page guard configuration was accepted")
			}
		})
	}
	hinted.StickyMotionMarkerDelta = false
	if _, err := hinted.Layout(); err == nil {
		t.Fatal("compact physical base hints accepted without an identified marker delta")
	}
	for _, flags := range []struct{ pages, marker bool }{{true, true}, {true, false}, {false, false}} {
		config := markerDelta
		config.StickyMotionPages = flags.pages
		config.StickyMotionMarkerDelta = flags.marker
		config.StickyMotionPrelockRead = true
		_, err := config.Layout()
		if (err == nil) != (flags.pages && flags.marker) {
			t.Fatalf("compact pre-lock read with pages=%t marker=%t: %v", flags.pages, flags.marker, err)
		}
	}
	markerDelta.StickyMotionMarkerPrefetch = true
	if _, err := markerDelta.Layout(); err == nil {
		t.Fatal("compact marker delta admitted legacy canonical prefetch")
	}

	for _, tc := range []struct {
		name   string
		change func(*Config)
	}{
		{"coupled authority", func(c *Config) { c.DurableStickyOwnership = false }},
		{"full-scanning work", func(c *Config) { c.ScopedWorkIndex = false }},
		{"event-driven", func(c *Config) { c.SimulationMode = simulation.EventDriven }},
		{"event deadline work and transfer", func(c *Config) {
			c.SimulationMode, c.RevisionedWorkIndex = simulation.EventDriven, true
			c.EventWorkMarkerDelta, c.EventTimerWorkCache, c.EventSettledWorkCache, c.EventDeadlineWorkIndex = true, true, true, true
			c.DurableEventTimerTransfer, c.DurableEventTimerActivation = true, true
		}},
		{"editable geometry with standby", func(c *Config) {
			c.Standby = []Standby{{Cell: "cell", Node: "spare"}}
			c.MemberLeaseTTL = 3 * time.Second
			c.DurableStickyGeometry = true
		}},
		{"sticky resize", func(c *Config) { c.DurableStickyGeometry, c.DurableStickyResize = true, true }},
		{"sticky balance", func(c *Config) {
			c.DurableStickyGeometry, c.DurableStickyResize, c.DurableStickyBalance = true, true, true
		}},
		{"fused read", func(c *Config) { c.RevisionedWorkIndex, c.FusedWorkTickRead = true, true }},
		{"revision hints", func(c *Config) {
			c.RevisionedWorkIndex, c.FusedWorkTickRead, c.RevisionHintedWorkRead = true, true, true
		}},
		{"sticky marker delta and prefetch", func(c *Config) {
			c.RevisionedWorkIndex, c.FusedWorkTickRead, c.RevisionHintedWorkRead = true, true, true
			c.StickyMotionMarkerDelta, c.StickyMotionMarkerPrefetch = true, true
		}},
		{"batched handoff", func(c *Config) { c.DurableHandoffBatch = true }},
		{"target commit", func(c *Config) { c.DurableHandoffBatch, c.DurableTargetCommit = true, true }},
	} {
		t.Run("reject/"+tc.name, func(t *testing.T) {
			config := base
			tc.change(&config)
			if _, err := config.Layout(); err == nil {
				t.Fatal("incompatible configuration was accepted")
			}
			config.StickyMotionPages = false
			if _, err := config.Layout(); err != nil {
				t.Fatalf("existing behavior with compact mode disabled changed: %v", err)
			}
		})
	}

	path := filepath.Join(t.TempDir(), "mesh.json")
	raw, err := json.Marshal(base)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if loaded, err := LoadConfig(path); err != nil || !loaded.StickyMotionPages {
		t.Fatalf("sticky_motion_pages JSON failed to round-trip: enabled=%t err=%v", loaded.StickyMotionPages, err)
	}
}

func TestStickyMotionPagesLeasedStandbyConfig(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	base := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "primary", Bounds: bounds}},
		Standby:     []Standby{{Cell: "cell", Node: "spare", Zone: "zone-b"}},
		Secret:      "peer", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
		DurableStickyOwnership: true, ScopedWorkIndex: true, StickyMotionPages: true,
	}
	if _, err := base.Layout(); err == nil {
		t.Fatal("accepted compact standby without member leases")
	}
	base.MemberLeaseTTL = 3 * time.Second
	if _, err := base.Layout(); err != nil {
		t.Fatalf("rejected fixed compact standby: %v", err)
	}
	base.RevisionedWorkIndex, base.StickyMotionMarkerDelta = true, true
	path := filepath.Join(t.TempDir(), "mesh.json")
	raw, err := json.Marshal(base)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadConfig(path)
	if err != nil || !loaded.StickyMotionPages || !loaded.RevisionedWorkIndex || !loaded.StickyMotionMarkerDelta ||
		loaded.MemberLeaseTTL != base.MemberLeaseTTL || len(loaded.Standby) != 1 || loaded.Standby[0] != base.Standby[0] {
		t.Fatalf("compact standby JSON lost the roster, lease or mode: %+v %v", loaded, err)
	}

	for _, tc := range []struct {
		name    string
		standby Standby
	}{
		{"unconfigured Cell", Standby{Cell: "unknown", Node: "spare"}},
		{"active NodeID", Standby{Cell: "cell", Node: "primary"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := base
			config.Standby = []Standby{tc.standby}
			if _, err := config.Layout(); err == nil {
				t.Fatalf("accepted invalid compact standby %+v", tc.standby)
			}
		})
	}
}

func TestGuardedInputEndpointsValidation(t *testing.T) {
	base := Config{DurableStickyOwnership: true, StickyMotionGuardedRouteHint: true,
		Standby:               []Standby{{Node: "west-spare", Cell: "west"}, {Node: "east-spare", Cell: "east"}},
		GuardedInputEndpoints: []string{"http://backup:9031", "https://other"}}
	if err := base.ValidateGuardedInputEndpoints([]string{"http://ingress"}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		changes func(*Config)
		ingress []string
	}{
		{name: "guarded routing disabled", changes: func(c *Config) { c.StickyMotionGuardedRouteHint = false }},
		{name: "sticky disabled", changes: func(c *Config) { c.DurableStickyOwnership = false }},
		{name: "standby absent", changes: func(c *Config) { c.Standby = nil }},
		{name: "too many", changes: func(c *Config) { c.GuardedInputEndpoints = append(c.GuardedInputEndpoints, "http://third") }},
		{name: "bad port", changes: func(c *Config) { c.GuardedInputEndpoints = []string{"http://backup:123456"} }},
		{name: "has path", changes: func(c *Config) { c.GuardedInputEndpoints = []string{"http://backup/other"} }},
		{name: "has user info", changes: func(c *Config) { c.GuardedInputEndpoints = []string{"http://user@backup"} }},
		{name: "too long", changes: func(c *Config) {
			c.GuardedInputEndpoints = []string{"http://" + strings.Repeat("x", maxGuardedEndpointBytes)}
		}},
		{name: "duplicate allowlist", changes: func(c *Config) { c.GuardedInputEndpoints = []string{"https://backup", "https://BACKUP:443/"} }},
		{name: "duplicate ingress", ingress: []string{"http://BACKUP:9031/"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := base
			if tc.changes != nil {
				tc.changes(&config)
			}
			if err := config.ValidateGuardedInputEndpoints(tc.ingress); err == nil {
				t.Fatal("accepted an invalid guard-only allowlist")
			}
		})
	}
}

func TestStandbyColdReadParallelismConfig(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	c := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "primary", Bounds: bounds}},
		Standby:     []Standby{{Cell: "cell", Node: "spare", Zone: "zone-b"}},
		Secret:      "peer", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
		MemberLeaseTTL: 3 * time.Second, DurableStickyOwnership: true,
		ScopedWorkIndex: true, RevisionedWorkIndex: true, StickyMotionPages: true,
		StickyMotionPageGuards: true, StickyMotionPageWireV2: true, StickyMotionMarkerDelta: true,
		StickyMotionBaseHints: true, StickyMotionGuardReuse: true,
		StickyMotionGuardReuseRebase: true, StickyMotionTickVelocity: true,
	}
	for _, parallelism := range []int{0, 2, 3, 4} {
		c.StandbyColdReadParallelism = parallelism
		if _, err := c.Layout(); err != nil {
			t.Fatalf("valid parallelism %d: %v", parallelism, err)
		}
	}
	for _, tc := range []struct {
		name   string
		change func(*Config)
	}{
		{"negative", func(c *Config) { c.StandbyColdReadParallelism = -1 }},
		{"serial", func(c *Config) { c.StandbyColdReadParallelism = 1 }},
		{"wide", func(c *Config) { c.StandbyColdReadParallelism = 5 }},
		{"no standby", func(c *Config) { c.Standby = nil }},
		{"legacy pages", func(c *Config) { c.StickyMotionPageWireV2 = false }},
		{"no rebase", func(c *Config) { c.StickyMotionGuardReuseRebase = false }},
		{"scalar cold", func(c *Config) { c.StickyMotionScalarColdInventory = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := c
			tc.change(&config)
			if _, err := config.Layout(); err == nil {
				t.Fatal("accepted incompatible cold standby inventory")
			}
		})
	}
}

func TestStandbyFailureProbeGraceConfig(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	base := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "primary", Bounds: bounds}},
		Standby:     []Standby{{Cell: "cell", Node: "spare"}}, StoreEndpoints: []string{"http://127.0.0.1:2379"},
		Secret: "peer", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
		MemberLeaseTTL: 3 * time.Second, DurableStickyOwnership: true,
		ScopedWorkIndex: true, RevisionedWorkIndex: true, StickyMotionPages: true,
		StickyMotionPageGuards: true, StickyMotionPageWireV2: true, StickyMotionMarkerDelta: true,
	}
	for _, grant := range []time.Duration{0, 750 * time.Millisecond, time.Second, 3*time.Second - time.Nanosecond} {
		config := base
		config.StandbyFailureProbeGrace = grant
		if _, err := config.Layout(); err != nil {
			t.Fatalf("valid grace %s: %v", grant, err)
		}
	}
	for _, tc := range []struct {
		name   string
		change func(*Config)
	}{
		{"negative", func(c *Config) { c.StandbyFailureProbeGrace = -time.Nanosecond }},
		{"too short", func(c *Config) { c.StandbyFailureProbeGrace = 750*time.Millisecond - time.Nanosecond }},
		{"equal to lease", func(c *Config) { c.StandbyFailureProbeGrace = c.MemberLeaseTTL }},
		{"no lease", func(c *Config) { c.MemberLeaseTTL = 0 }},
		{"no store", func(c *Config) { c.StoreEndpoints = nil }},
		{"no standby", func(c *Config) { c.Standby = nil }},
		{"no guarded pages", func(c *Config) { c.StickyMotionPageWireV2 = false }},
		{"standby in other Cell", func(c *Config) { c.Standby = []Standby{{Cell: "elsewhere", Node: "spare"}} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := base
			config.StandbyFailureProbeGrace = time.Second
			tc.change(&config)
			if _, err := config.Layout(); err == nil {
				t.Fatal("accepted incompatible standby failure probing")
			}
		})
	}
	encoded, err := json.Marshal(base)
	if err != nil || strings.Contains(string(encoded), "standby_failure_probe_grace") {
		t.Fatalf("zero grace must preserve the original schema: %v", err)
	}
	base.StandbyFailureProbeGrace = time.Second
	encoded, err = json.Marshal(base)
	if err != nil || !strings.Contains(string(encoded), `"standby_failure_probe_grace":1000000000`) {
		t.Fatalf("grace must be encoded in nanoseconds: %v", err)
	}
}
