package workload

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/protocol/mesh"
)

const (
	maxEntities            = 2_000_000
	maxRounds              = 1_000_000
	maxMeasurements        = 32_000_000
	maxParallelism         = 256
	maxSLGTroopParallelism = 32
)

type Config struct {
	Scenario      string
	Distribution  string
	Entities      int
	Observers     int
	Movers        int
	NPCPatrol     bool
	BatchAOI      bool
	AOILimit      int
	MMOAOIRadius  float64
	Parallelism   int // Zero uses serial execution.
	Cells         int
	Size          float64
	ChunkSize     float64
	TickHz        int
	Samples       int
	Duration      time.Duration
	RoundInterval time.Duration // Zero uses the existing Tick-based cadence.
	Seed          int64
	MeshPath      string
	Worlds        []string

	// BalancedCrossing alternates starting sides per shared edge for MMO cross-all.
	BalancedCrossing bool
	// MMORoundRecovery enables bounded replay in independently paced mesh MMO rounds.
	MMORoundRecovery bool
	// GuardedInputHTTPTrace captures transport timing for direct guarded input HTTP calls during mesh MMO rounds.
	GuardedInputHTTPTrace bool
	// MMOSetupSpawnBatch batches only stationary NPC creation after serial player joins.
	MMOSetupSpawnBatch bool
	// MMOEstablishedAOI primes the existing supplier cursor after the setup projection barrier.
	MMOEstablishedAOI bool

	// SLGChunkCoverage enables coarse candidates for large SLG camera batches.
	SLGChunkCoverage bool
	// SLGFocusedCameras samples camera centers near the central Cell crossing.
	SLGFocusedCameras bool
	// SLGRetainedObservation retains remote candidates across SLG mesh batches.
	SLGRetainedObservation bool
	// SLGTroopParallelism opts into phased dispatch for mesh pan and zoom runs.
	// Zero preserves the original serial SLG workload.
	SLGTroopParallelism int

	// WorkloadStarted runs after setup and marks entry into the measured
	// workload. A callback error aborts before the first round.
	WorkloadStarted func(time.Time) error
	// WorkloadRoundComplete observes the number of completed offered rounds.
	// The callback should return promptly and is called on the workload loop.
	WorkloadRoundComplete func(int)
}

type runConfig struct {
	Config
	bounds        foundation.Bounds
	cells         []partition.Cell
	mode          simulation.Mode
	tick          time.Duration
	roundInterval time.Duration
	rounds        int
	receiptLimit  int
	mesh          mesh.Config
}

func (c Config) prepare() (runConfig, error) {
	p := runConfig{Config: c}
	if p.Scenario != "mmo" && p.Scenario != "slg" {
		return p, fmt.Errorf("scenario must be mmo or slg")
	}
	if p.MMORoundRecovery && (p.Scenario != "mmo" || p.MeshPath == "" || p.Duration <= 0 || p.RoundInterval <= 0) {
		return p, fmt.Errorf("mmo-round-recovery requires fixed-duration mesh MMO with an explicit round interval")
	}
	if p.GuardedInputHTTPTrace && (p.Scenario != "mmo" || p.MeshPath == "") {
		return p, fmt.Errorf("guarded-input-http-trace requires mesh MMO")
	}
	if p.SLGChunkCoverage && p.Scenario != "slg" {
		return p, fmt.Errorf("slg-chunk-coverage requires the slg scenario")
	}
	if p.SLGFocusedCameras && p.Scenario != "slg" {
		return p, fmt.Errorf("slg-focused-cameras requires the slg scenario")
	}
	if p.SLGRetainedObservation && (p.Scenario != "slg" || p.MeshPath == "" || !p.BatchAOI) {
		return p, fmt.Errorf("slg-retained-observation requires the slg scenario, a mesh, and batch-aoi")
	}
	if p.MMOAOIRadius < 0 || math.IsNaN(p.MMOAOIRadius) || math.IsInf(p.MMOAOIRadius, 0) ||
		p.Scenario != "mmo" && p.MMOAOIRadius != 0 {
		return p, fmt.Errorf("mmo-aoi-radius must be finite, nonnegative and only used with mmo")
	}
	if p.AOILimit < 0 || (p.Scenario == "slg" && p.AOILimit != 0) {
		return p, fmt.Errorf("aoi-limit must be nonnegative and is only supported for mmo")
	}
	if p.Parallelism == 0 {
		p.Parallelism = 1
	}
	if p.Parallelism < 1 || p.Parallelism > maxParallelism || (p.Scenario == "slg" && p.Parallelism != 1) {
		return p, fmt.Errorf("parallelism must be between 1 and %d and values above 1 require mmo", maxParallelism)
	}
	profiles := []string{"uniform", "walk", "cross", "cross-all", "hotspot"}
	p.mode = simulation.FixedTick
	if p.Scenario == "slg" {
		if p.NPCPatrol {
			return p, fmt.Errorf("npc-patrol requires the mmo scenario")
		}
		profiles = []string{"pan", "zoom", "arrivals", "war"}
		p.mode = simulation.EventDriven
	}
	if p.Distribution == "" {
		p.Distribution = profiles[0]
	}
	if p.BalancedCrossing && (p.Scenario != "mmo" || p.Distribution != "cross-all") {
		return p, fmt.Errorf("balanced-crossing requires the mmo scenario and cross-all distribution")
	}
	if !slices.Contains(profiles, p.Distribution) {
		return p, fmt.Errorf("%s distribution must be one of %s", p.Scenario, strings.Join(profiles, ", "))
	}
	if p.SLGTroopParallelism < 0 || p.SLGTroopParallelism > maxSLGTroopParallelism ||
		(p.SLGTroopParallelism > 0 && (p.Scenario != "slg" || p.MeshPath == "" ||
			(p.Distribution != "pan" && p.Distribution != "zoom"))) {
		return p, fmt.Errorf("slg-troop-parallelism must be 0 or 1–%d with mesh SLG pan or zoom", maxSLGTroopParallelism)
	}
	if p.Entities < 1 || p.Entities > maxEntities || p.Observers < 0 || p.Observers > maxEntities ||
		p.Movers < 0 || p.Movers > p.Entities || (p.Scenario == "mmo" && p.Observers > p.Entities) {
		return p, fmt.Errorf("invalid entity, observer or mover count (maximum %d)", maxEntities)
	}
	if p.Distribution == "war" && p.Movers < 2 {
		return p, fmt.Errorf("war requires two or more troop movers")
	}
	if (p.MeshPath == "") != (len(p.Worlds) == 0) {
		return p, fmt.Errorf("mesh and worlds must be specified together")
	}
	if p.TickHz < 0 || p.TickHz > 1000 {
		return p, fmt.Errorf("tick-hz must be between 1 and 1000")
	}
	if p.TickHz != 0 {
		p.tick = time.Second / time.Duration(p.TickHz)
	}
	if p.MeshPath != "" {
		if err := p.configureMesh(); err != nil {
			return p, err
		}
	} else if err := p.configureLocal(); err != nil {
		return p, err
	}
	if p.MMOSetupSpawnBatch && (p.Scenario != "mmo" || p.NPCPatrol || !p.mesh.DurableSetupSpawnBatch ||
		p.Entities <= max(p.Movers, p.Observers) || len(p.Worlds) != len(p.mesh.Assignments)) {
		return p, fmt.Errorf("mmo-setup-spawn-batch requires stationary NPCs and all Workers of an opted-in fixed durable MMO mesh")
	}
	if p.MMOEstablishedAOI && (!p.MMOSetupSpawnBatch || !p.BatchAOI || !p.mesh.ReplicaSupplierSnapshotDelta ||
		p.Observers == 0 || p.Duration <= 0 || p.RoundInterval <= 0) {
		return p, fmt.Errorf("mmo-established-aoi requires fixed-duration batched MMO with observers, ordered durable setup and supplier delta")
	}
	if p.tick > time.Hour {
		return p, fmt.Errorf("tick interval exceeds one hour")
	}
	if p.Duration < 0 || p.Samples < 0 || (p.Duration > 0 && p.Samples > 0) {
		return p, fmt.Errorf("specify one positive samples or duration value")
	}
	if p.RoundInterval < 0 || p.RoundInterval > time.Hour {
		return p, fmt.Errorf("round-interval must be positive and at most one hour when specified")
	}
	p.roundInterval = p.RoundInterval
	if p.roundInterval == 0 {
		p.roundInterval = p.tick
	}
	p.rounds = p.Samples
	if p.Duration > 0 {
		rounds := p.Duration / p.roundInterval
		if p.Duration%p.roundInterval != 0 {
			rounds++
		}
		if rounds > maxRounds {
			return p, fmt.Errorf("duration exceeds %d rounds at the configured round interval", maxRounds)
		}
		p.rounds = int(rounds)
	}
	if p.rounds == 0 {
		p.Samples, p.rounds = 20, 20
	}
	perRound := int64(p.Movers) + int64(p.Observers) + 2 // cadence and advancement
	if p.Scenario == "mmo" {
		if p.Movers > 0 {
			perRound++ // Wall duration of the input phase.
		}
		if p.Observers > 0 {
			perRound++ // Wall duration of the observation phase.
		}
	}
	if p.BatchAOI && p.Observers > 0 {
		perRound++
		if p.Scenario == "mmo" && p.mesh.ReplicaSupplierSnapshot {
			perRound += 4 // Manifest, supplier reads, local assembly and confirmation.
		}
	}
	if p.Scenario == "slg" {
		perRound += 2 * int64(p.Movers) // poll before/after advancing
		if p.Distribution == "war" {
			perRound += int64(p.Movers) / 2
		}
	}
	if p.rounds > maxRounds || int64(p.rounds)*perRound+int64(p.Entities) > maxMeasurements {
		return p, fmt.Errorf("run exceeds %d rounds or %d latency samples, reduce samples/duration or actors", maxRounds, maxMeasurements)
	}
	p.receiptLimit = max(1, (p.Movers+p.Movers/2)*p.rounds)
	return p, nil
}

func (p *runConfig) configureLocal() error {
	if p.tick == 0 {
		p.TickHz, p.tick = 20, 50*time.Millisecond
	}
	if p.Size == 0 {
		p.Size = 256
		if p.Scenario == "slg" {
			p.Size = 4096
		}
	}
	if p.ChunkSize == 0 {
		p.ChunkSize = 16
	}
	if p.Size < 8 || p.Size > 1<<20 || math.IsNaN(p.Size) || !foundation.ValidGridSize(p.ChunkSize) {
		return fmt.Errorf("local size must be in [8,1048576] with positive finite chunk-size")
	}
	if p.Cells == 0 {
		p.Cells = 1
	}
	if p.Cells != 1 && p.Cells != 2 && p.Cells != 4 && p.Cells != 8 {
		return fmt.Errorf("local cells must be 1, 2, 4 or 8")
	}
	half := p.Size / 2
	p.bounds = foundation.Bounds{Min: foundation.Vec2{X: -half, Y: -half}, Max: foundation.Vec2{X: half, Y: half}}
	p.cells = localCells(p.bounds, p.Cells)
	return nil
}

func (p *runConfig) configureMesh() error {
	config, err := mesh.LoadConfig(p.MeshPath)
	if err != nil {
		return fmt.Errorf("load mesh config: %w", err)
	}
	if p.tick != 0 && p.tick != config.TickInterval {
		return fmt.Errorf("tick-hz conflicts with mesh tick_interval")
	}
	mode := config.SimulationMode
	if mode == "" {
		mode = simulation.FixedTick
	}
	if p.Scenario == "mmo" && mode == simulation.EventDriven {
		return fmt.Errorf("MMO mesh requires fixed or hybrid simulation")
	}
	width, height := config.Bounds.Max.X-config.Bounds.Min.X, config.Bounds.Max.Y-config.Bounds.Min.Y
	if width < 8 || height < 8 || width > 1<<20 || height > 1<<20 {
		return fmt.Errorf("mesh bounds must span [8,1048576] per axis")
	}
	if p.Size != 0 && (p.Size != width || p.Size != height) {
		return fmt.Errorf("size conflicts with mesh bounds")
	}
	if p.ChunkSize != 0 && p.ChunkSize != config.ChunkSize {
		return fmt.Errorf("chunk-size conflicts with mesh config")
	}
	if p.Cells != 0 && p.Cells != len(config.Assignments) {
		return fmt.Errorf("cells conflicts with mesh config")
	}
	worlds := make([]string, len(p.Worlds))
	for i, raw := range p.Worlds {
		endpoint := strings.TrimRight(strings.TrimSpace(raw), "/")
		if !mesh.ValidEndpoint(endpoint) || slices.Contains(worlds[:i], endpoint) {
			return fmt.Errorf("mesh worlds must be distinct HTTP base URLs")
		}
		worlds[i] = endpoint
	}
	p.Worlds = worlds
	p.bounds, p.mode, p.tick, p.mesh = config.Bounds, mode, config.TickInterval, config
	p.ChunkSize = config.ChunkSize
	p.Cells = len(config.Assignments)
	p.cells = make([]partition.Cell, 0, p.Cells)
	for _, a := range config.Assignments {
		p.cells = append(p.cells, partition.Cell{ID: a.Cell, Bounds: a.Bounds})
	}
	return nil
}

func localCells(bounds foundation.Bounds, n int) []partition.Cell {
	cols, rows := min(4, n), max(1, n/4)
	if n == 4 {
		cols, rows = 2, 2
	}
	width, height := (bounds.Max.X-bounds.Min.X)/float64(cols), (bounds.Max.Y-bounds.Min.Y)/float64(rows)
	cells := make([]partition.Cell, 0, n)
	for y := range rows {
		for x := range cols {
			b := foundation.Bounds{
				Min: foundation.Vec2{X: bounds.Min.X + width*float64(x), Y: bounds.Min.Y + height*float64(y)},
				Max: foundation.Vec2{X: bounds.Min.X + width*float64(x+1), Y: bounds.Min.Y + height*float64(y+1)},
			}
			if x == cols-1 {
				b.Max.X = bounds.Max.X
			}
			if y == rows-1 {
				b.Max.Y = bounds.Max.Y
			}
			cells = append(cells, partition.Cell{ID: foundation.CellID("cell-" + strconv.Itoa(len(cells))), Bounds: b})
		}
	}
	return cells
}
