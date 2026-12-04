// Package workload runs reproducible MMO and SLG profile workloads.
package workload

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"net/http"
	goRuntime "runtime"
	"slices"
	"strconv"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/protocol/mesh"
)

type Report struct {
	Scenario                  string            `json:"scenario"`
	Distribution              string            `json:"distribution"`
	Backend                   string            `json:"backend"`
	SimulationMode            string            `json:"simulation_mode"`
	Bounds                    foundation.Bounds `json:"bounds"`
	ChunkSize                 float64           `json:"chunk_size"`
	Cells                     int               `json:"cells"`
	WorldNodes                int               `json:"world_nodes"`
	IngressEndpoints          int               `json:"ingress_endpoints,omitempty"`
	Entities                  int               `json:"entities_requested"`
	Spawned                   int               `json:"entities_spawned"`
	Observers                 int               `json:"observers"`
	Movers                    int               `json:"movers"`
	BalancedCrossing          bool              `json:"balanced_crossing,omitempty"`
	NPCPatrol                 bool              `json:"npc_patrol,omitempty"`
	BatchAOI                  bool              `json:"batch_aoi,omitempty"`
	SLGChunkCoverage          bool              `json:"slg_chunk_coverage,omitempty"`
	SLGFocusedCameras         bool              `json:"slg_focused_cameras,omitempty"`
	SLGRetainedObservation    bool              `json:"slg_retained_observation,omitempty"`
	AOILimit                  int               `json:"aoi_limit,omitempty"`
	Parallelism               int               `json:"parallelism"`
	Seed                      int64             `json:"seed"`
	TickIntervalNS            int64             `json:"tick_interval_ns"`
	RoundIntervalNS           int64             `json:"round_interval_ns,omitempty"`
	RoundSchedule             *RoundSchedule    `json:"round_schedule,omitempty"`
	RoundOverruns             []RoundOverrun    `json:"round_overruns,omitempty"`
	RoundsRequested           int               `json:"rounds_requested"`
	RoundsCompleted           int               `json:"rounds_completed"`
	DurationRequestedNS       int64             `json:"duration_requested_ns,omitempty"`
	Paced                     bool              `json:"paced"`
	WallStarted               time.Time         `json:"wall_started"`
	WorkloadStartedUnixNS     int64             `json:"workload_started_unix_ns,omitempty"`
	WorkloadEndedUnixNS       int64             `json:"workload_ended_unix_ns,omitempty"`
	GoVersion                 string            `json:"go_version"`
	OS                        string            `json:"os"`
	Architecture              string            `json:"architecture"`
	LogicalCPUs               int               `json:"logical_cpus"`
	MaxProcs                  int               `json:"gomaxprocs"`
	GitCommit                 string            `json:"git_commit,omitempty"`
	GitModified               bool              `json:"git_modified"`
	Setup                     Phase             `json:"setup"`
	Workload                  Phase             `json:"workload"`
	Runtime                   RuntimeMetrics    `json:"runtime"`
	HTTP                      *HTTPMetrics      `json:"http,omitempty"`
	GuardedInputHTTP          *GuardedInputHTTP `json:"guarded_input_http,omitempty"`
	CadenceLagNS              *Percentiles      `json:"cadence_lag_ns,omitempty"`
	VisibleItems              uint64            `json:"visible_items"`
	Arrivals                  int               `json:"arrivals"`
	MarchesPending            int               `json:"marches_pending"`
	MoverOwnershipTransitions *uint64           `json:"mover_ownership_transitions,omitempty"`
	MoverGhostReplicas        *uint64           `json:"mover_ghost_replicas_at_end,omitempty"`

	// MMOPhaseLatencyNS includes local dispatch and worker joins. Its observe
	// phase also includes optional observation frame capture.
	MMOPhaseLatencyNS      map[string]Percentiles `json:"mmo_phase_latency_ns,omitempty"`
	MMOFirstRoundLatencyNS map[string]int64       `json:"mmo_first_round_latency_ns,omitempty"`
	MMORoundRecovery       *MMORoundRecovery      `json:"mmo_round_recovery,omitempty"`
	SupplierSnapshots      uint64                 `json:"supplier_snapshots,omitempty"`
	GuardedBackupAcks      uint64                 `json:"guarded_backup_acknowledgements,omitempty"`
	SupplierDelta          *SupplierDeltaEvidence `json:"supplier_delta,omitempty"`

	MMOSetupSpawnBatch         bool                `json:"mmo_setup_spawn_batch,omitempty"`
	MMOSetupProjectionRevision int64               `json:"mmo_setup_projection_revision,omitempty"`
	MMOEstablishedAOI          *MMOEstablishedAOI  `json:"mmo_established_aoi,omitempty"`
	MMOFirstFrameSupplier      *MMOSupplierCapture `json:"mmo_first_frame_supplier,omitempty"`

	SLGTroopParallelism   int             `json:"slg_troop_parallelism,omitempty"`
	SLGPhaseRounds        []SLGPhaseRound `json:"slg_phase_rounds,omitempty"`
	SLGPhaseRoundsOmitted int             `json:"slg_phase_rounds_omitted,omitempty"`
}

type SupplierDeltaEvidence struct {
	Frames            uint64 `json:"frames"`
	Changes           uint64 `json:"changes"`
	Resets            uint64 `json:"resets"`
	FallbackSnapshots uint64 `json:"fallback_snapshots"`
}

// MMORoundRecovery separates application replay attempts from the fixed logical offer.
type MMORoundRecovery struct {
	InputReplays    int `json:"input_replays"`
	InputsRecovered int `json:"inputs_recovered"`
	FrameReplays    int `json:"frame_replays"`
	FramesRecovered int `json:"frames_recovered"`
}

// RoundSchedule accounts for each offered slot when independent pace is
// enabled. A started but unfinished round is counted separately from its
// unstarted successors. A round overruns its slot if it finishes after the
// next planned start, even if no additional round is due inside the window.
type RoundSchedule struct {
	Started     int `json:"started"`
	Missed      int `json:"missed"`
	Interrupted int `json:"interrupted"`
	OverranSlot int `json:"overran_slot"`
}

// RoundOverrun describes a delayed fixed-offer slot. The ordinal is zero-based.
type RoundOverrun struct {
	RoundIndex int   `json:"round_index"`
	StartLagNS int64 `json:"start_lag_ns"`
	CostNS     int64 `json:"cost_ns"`
	OverrunNS  int64 `json:"overrun_ns"`
	InputNS    int64 `json:"input_ns,omitempty"`
	ObserveNS  int64 `json:"observe_ns,omitempty"`
}

const maxReportedRoundOverruns = 64

type environment struct {
	config    runConfig
	runtime   profile.PlanRuntime
	space     *world.Space
	origin    time.Time
	random    *rand.Rand
	network   *countedHTTP
	guardHTTP *guardedHTTPTransport
	report    *Report
	setup     measurements
	work      measurements
	moverIDs  []foundation.EntityID
}

type scenario interface {
	seed(context.Context) error
	step(context.Context, int)
}

// Run returns a JSON-ready report even when setup or an operation fails. A
// sampling run finishes all reachable rounds and returns its first failure.
func Run(ctx context.Context, requested Config) (Report, error) {
	config, err := requested.prepare()
	if err != nil {
		return Report{}, err
	}
	revision, modified := gitBuild()
	report := Report{
		Scenario: config.Scenario, Distribution: config.Distribution, Backend: "local",
		SimulationMode: string(config.mode), Bounds: config.bounds, ChunkSize: config.ChunkSize, Cells: config.Cells, WorldNodes: 1,
		Entities: config.Entities, Observers: config.Observers, Movers: config.Movers, BalancedCrossing: config.BalancedCrossing,
		NPCPatrol: config.NPCPatrol, BatchAOI: config.BatchAOI, AOILimit: config.AOILimit, Parallelism: config.Parallelism,
		MMOSetupSpawnBatch:     config.MMOSetupSpawnBatch,
		SLGChunkCoverage:       config.SLGChunkCoverage,
		SLGFocusedCameras:      config.SLGFocusedCameras,
		SLGRetainedObservation: config.SLGRetainedObservation,
		SLGTroopParallelism:    config.SLGTroopParallelism,
		Seed:                   config.Seed, TickIntervalNS: int64(config.tick),
		RoundsRequested: config.rounds, DurationRequestedNS: int64(config.Duration), Paced: config.Duration > 0 || config.MeshPath != "",
		WallStarted: time.Now().UTC(), GoVersion: goRuntime.Version(), OS: goRuntime.GOOS, Architecture: goRuntime.GOARCH,
		LogicalCPUs: goRuntime.NumCPU(), MaxProcs: goRuntime.GOMAXPROCS(0), GitCommit: revision, GitModified: modified,
	}
	if config.RoundInterval > 0 {
		report.Paced = true
		report.RoundIntervalNS = int64(config.RoundInterval)
		report.RoundSchedule = &RoundSchedule{Missed: config.rounds}
	}
	if config.MMORoundRecovery {
		report.MMORoundRecovery = &MMORoundRecovery{}
	}
	if config.MeshPath != "" {
		report.Backend = "mesh"
		report.WorldNodes = 0
		report.IngressEndpoints = len(config.Worlds)
	}
	env := environment{config: config, report: &report, origin: time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC),
		random: rand.New(rand.NewSource(config.Seed)), moverIDs: make([]foundation.EntityID, 0, config.Movers)}
	startSetup := time.Now()
	target, err := env.open(ctx)
	if err == nil {
		if strategy, ok := target.(*slgScenario); ok && config.SLGRetainedObservation {
			defer strategy.releaseCameraObserver(ctx)
		}
		err = target.seed(ctx)
	}
	setupTime := time.Since(startSetup)
	if err != nil && env.setup.first == nil {
		env.setup.first = err
	}
	if err != nil {
		report.Setup = env.setup.finish(setupTime)
		report.Workload = env.work.finish(0)
		return report, err
	}

	before := snapshotRuntime()
	meshRuntime, _ := env.runtime.(*profilemesh.Runtime)
	var initialGuardedBackupAcks uint64
	var initialSupplierCapture MMOSupplierCapture
	if meshRuntime != nil {
		initialGuardedBackupAcks = meshRuntime.GuardedBackupAcknowledgements()
		initialSupplierCapture = readSupplierCapture(meshRuntime)
	}
	var initialHTTP HTTPMetrics
	if env.network != nil {
		initialHTTP = env.network.snapshot()
	}

	start := time.Now()
	report.WorkloadStartedUnixNS = start.UnixNano()
	if config.WorkloadStarted != nil {
		if err := config.WorkloadStarted(start); err != nil {
			report.Setup = env.setup.finish(setupTime)
			report.Workload = env.work.finish(0)
			return report, fmt.Errorf("signal workload start: %w", err)
		}
	}
	if env.guardHTTP != nil {
		env.guardHTTP.active.Store(true)
	}
	lag, elapsed := runRounds(ctx, config, start, target.step, &report)
	if env.guardHTTP != nil {
		report.GuardedInputHTTP = env.guardHTTP.finish()
	}
	report.WorkloadEndedUnixNS = start.Add(elapsed).UnixNano()
	if meshRuntime != nil {
		report.GuardedBackupAcks = meshRuntime.GuardedBackupAcknowledgements() - initialGuardedBackupAcks
		report.SupplierSnapshots = meshRuntime.SupplierSnapshots() - initialSupplierCapture.Snapshots
		if config.mesh.ReplicaSupplierSnapshotDelta {
			diff := readSupplierCapture(meshRuntime).subtract(initialSupplierCapture)
			report.SupplierDelta = &diff.Delta
		}
	}
	after := snapshotRuntime()
	report.Runtime = runtimeDelta(before, after)
	if env.network != nil {
		values := env.network.snapshot().subtract(initialHTTP, elapsed)
		report.HTTP = &values
	}
	if report.Paced {
		slices.Sort(lag)
		dist := percentiles(lag)
		report.CadenceLagNS = &dist
	}
	if mmo, ok := target.(*mmoScenario); ok {
		for i := range report.RoundOverruns {
			overrun := &report.RoundOverruns[i]
			if overrun.RoundIndex < len(mmo.inputPhase) {
				overrun.InputNS = mmo.inputPhase[overrun.RoundIndex]
			}
			if overrun.RoundIndex < len(mmo.observePhase) {
				overrun.ObserveNS = mmo.observePhase[overrun.RoundIndex]
			}
		}
		report.MMOFirstRoundLatencyNS = mmo.firstRoundLatency()
		report.MMOPhaseLatencyNS = mmo.phaseLatency()
	}
	env.observeLocalOwners()
	report.Setup = env.setup.finish(setupTime)
	report.Workload = env.work.finish(elapsed)
	if contextErr := ctx.Err(); contextErr != nil {
		return report, contextErr
	}
	return report, env.work.first
}

func runRounds(ctx context.Context, config runConfig, start time.Time, step func(context.Context, int), report *Report) ([]int64, time.Duration) {
	roundCtx := ctx
	schedule := report.RoundSchedule
	var fixedEnd time.Time
	if schedule != nil && config.Duration > 0 {
		fixedEnd = start.Add(config.Duration)
		var cancel context.CancelFunc
		roundCtx, cancel = context.WithDeadline(ctx, fixedEnd)
		defer cancel()
	}
	var lag []int64
	for round := range config.rounds {
		if roundCtx.Err() != nil || (round > 0 && config.Duration > 0 && time.Since(start) >= config.Duration) {
			break
		}
		var planned, started time.Time
		if report.Paced {
			planned = start.Add(config.roundInterval * time.Duration(round))
			if !waitUntil(roundCtx, planned) {
				break
			}
			started = time.Now()
			if (!fixedEnd.IsZero() && !started.Before(fixedEnd)) ||
				(round > 0 && config.Duration > 0 && started.Sub(start) >= config.Duration) {
				break
			}
			lag = append(lag, int64(max(0, started.Sub(planned))))
		}
		if schedule != nil {
			schedule.Started++
		}
		var slotErr error
		if config.MMORoundRecovery {
			slot, cancel := context.WithDeadline(roundCtx, planned.Add(config.roundInterval))
			step(slot, round)
			slotErr = slot.Err()
			cancel()
		} else {
			step(roundCtx, round)
		}
		if schedule != nil {
			finished := time.Now()
			if extra := finished.Sub(planned.Add(config.roundInterval)); extra > 0 {
				schedule.OverranSlot++
				if len(report.RoundOverruns) < maxReportedRoundOverruns {
					report.RoundOverruns = append(report.RoundOverruns, RoundOverrun{
						RoundIndex: round, StartLagNS: int64(max(0, started.Sub(planned))),
						CostNS: int64(finished.Sub(started)), OverrunNS: int64(extra),
					})
				}
			}
			if !fixedEnd.IsZero() && !finished.Before(fixedEnd) {
				break
			}
		}
		if roundCtx.Err() != nil {
			break
		}
		if slotErr != nil {
			continue
		}
		report.RoundsCompleted++
		if config.WorkloadRoundComplete != nil {
			config.WorkloadRoundComplete(report.RoundsCompleted)
		}
	}
	if schedule != nil {
		schedule.Missed = config.rounds - schedule.Started
		schedule.Interrupted = schedule.Started - report.RoundsCompleted
	}
	if !fixedEnd.IsZero() {
		// Keep early completion's idle tail inside the same measurement
		// window. Bound any canceled operation's drain to the offered end.
		waitUntil(ctx, fixedEnd)
		return lag, min(time.Since(start), config.Duration)
	}
	return lag, time.Since(start)
}

func waitUntil(ctx context.Context, at time.Time) bool {
	if wait := time.Until(at); wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return false
		case <-timer.C:
		}
	}
	return ctx.Err() == nil
}

func (e *environment) open(ctx context.Context) (scenario, error) {
	p := e.config
	var owners map[foundation.CellID]foundation.NodeID
	if p.MeshPath == "" {
		kernel, err := world.New(world.Config{ID: "bot", Spaces: []world.SpaceConfig{{
			ID: "benchmark", Bounds: p.bounds, Cells: p.cells, Mode: p.mode, ChunkSize: p.ChunkSize, IndexSize: p.ChunkSize,
			GhostMargin: min(21, p.Size/8), TickInterval: p.tick, EventLimit: max(1, 2*p.Movers),
		}}})
		if err != nil {
			return nil, err
		}
		e.space, _ = kernel.Space("benchmark")
		e.runtime, err = profile.NewLocal(e.space, e.origin, profile.WithReceiptLimit(p.receiptLimit))
		if err != nil {
			return nil, err
		}
	} else {
		client := mesh.NewHTTPClient()
		e.network = &countedHTTP{transport: client.Transport}
		if p.GuardedInputHTTPTrace {
			e.guardHTTP = newGuardedHTTPTransport(client.Transport, p.Worlds, p.mesh.GuardedInputEndpoints)
			e.network.transport = e.guardHTTP
		}
		client.Transport = e.network
		discovery, err := measure(&e.setup, "discover", func() (mesh.Discovery, error) { return discover(ctx, p, client) })
		if err != nil {
			return nil, err
		}
		if discovery.Topology.Bounds != p.bounds {
			return nil, fmt.Errorf("live mesh bounds differ from the config")
		}
		layout, err := discovery.Topology.Layout()
		if err != nil {
			return nil, err
		}
		e.config.cells = layout.Cells()
		if e.config.Distribution == "cross-all" {
			owners = make(map[foundation.CellID]foundation.NodeID, len(discovery.Topology.Assignments))
			for _, assignment := range discovery.Topology.Assignments {
				owners[assignment.Cell] = assignment.Node
			}
		}
		e.report.Cells = len(e.config.cells)
		e.report.WorldNodes = len(discovery.Topology.Assignments)
		e.runtime, err = profilemesh.New(p.mesh, p.Worlds, client)
		if err != nil {
			return nil, err
		}
	}
	if p.Scenario == "mmo" {
		return newMMO(e, owners)
	}
	return newSLG(e)
}

func discover(ctx context.Context, p runConfig, client *http.Client) (mesh.Discovery, error) {
	var err error
	for _, endpoint := range p.Worlds {
		var discovery mesh.Discovery
		err = mesh.Call(ctx, client, endpoint, "/internal/v3/discover", p.mesh.Secret, mesh.Empty{}, &discovery)
		if err != nil {
			continue
		}
		active := make(map[foundation.NodeID]foundation.CellID, len(discovery.Members))
		for _, member := range discovery.Members {
			active[member.Node] = member.Cell
		}
		for _, assignment := range discovery.Topology.Assignments {
			if active[assignment.Node] != assignment.Cell {
				return mesh.Discovery{}, fmt.Errorf("assigned worker %q is unavailable", assignment.Node)
			}
		}
		return discovery, nil
	}
	return mesh.Discovery{}, fmt.Errorf("discover mesh: %w", err)
}

func (e *environment) observeLocalOwners() {
	if e.space == nil {
		return
	}
	var transitions, replicas uint64
	for _, id := range e.moverIDs {
		if auth, ok := e.space.Owner(id); ok {
			transitions += uint64(auth.Epoch - 1)
		}
		for _, cell := range e.config.cells {
			if _, ok := e.space.Ghost(cell.ID, id); ok {
				replicas++
			}
		}
	}
	e.report.MoverOwnershipTransitions = &transitions
	e.report.MoverGhostReplicas = &replicas
}

func (e *environment) point() foundation.Vec2 {
	b := e.config.bounds
	return clip(b, foundation.Vec2{X: b.Min.X + (b.Max.X-b.Min.X)*e.random.Float64(), Y: b.Min.Y + (b.Max.Y-b.Min.Y)*e.random.Float64()})
}

func (e *environment) near(point foundation.Vec2, width float64) foundation.Vec2 {
	return clip(e.config.bounds, foundation.Vec2{X: point.X + (e.random.Float64()-.5)*width, Y: point.Y + (e.random.Float64()-.5)*width})
}

func (e *environment) now() time.Time {
	if e.space == nil {
		return time.Now().UTC()
	}
	_, now := e.space.Time()
	return e.origin.Add(time.Duration(now))
}

func clip(b foundation.Bounds, p foundation.Vec2) foundation.Vec2 {
	return foundation.Vec2{
		X: min(max(p.X, b.Min.X), math.Nextafter(b.Max.X, b.Min.X)),
		Y: min(max(p.Y, b.Min.Y), math.Nextafter(b.Max.Y, b.Min.Y)),
	}
}

func center(b foundation.Bounds) foundation.Vec2 {
	return foundation.Vec2{X: b.Min.X + (b.Max.X-b.Min.X)/2, Y: b.Min.Y + (b.Max.Y-b.Min.Y)/2}
}

func intent(action string, round int) string { return action + "-" + strconv.Itoa(round) }
