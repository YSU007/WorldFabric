package sandbox

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/runtimeevents"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
	"distributed_world_engine/scenario"
)

const (
	WorkerRecovery    = "worker-crash-recovery"
	StandbyTakeover   = "standby-authority-takeover"
	StorageRecovery   = "storage-outage-recovery"
	MigrationFailure  = "migration-source-failure"
	DurableHandoff    = "durable-cross-worker-handoff"
	LinkRecovery      = "worker-link-recovery"
	GatewayRecovery   = "gateway-session-after-worker-failure"
	ObserverHandoff   = "debug-observer-cross-worker-handoff"
	FixedMeshCoverage = "fixed-mesh-spatial-coverage"
)

var experimentNames = [...]struct {
	id   string
	name string
}{
	{WorkerRecovery, "Worker crash and restart"},
	{StandbyTakeover, "Standby authority takeover"},
	{StorageRecovery, "Storage outage and recovery"},
	{MigrationFailure, "Source Worker failure after destination Ready"},
	{DurableHandoff, "Durable cross-Worker authority handoff"},
	{LinkRecovery, "Worker command link delay and recovery"},
	{GatewayRecovery, "Gateway session after Worker failure"},
	{ObserverHandoff, "Debug Observer configuration during Worker handoff"},
	{FixedMeshCoverage, "Spatial coverage during a fixed Mesh Worker restart"},
}

func Experiments() []string {
	ids := make([]string, 0, len(experimentNames))
	for _, experiment := range experimentNames {
		ids = append(ids, experiment.id)
	}
	return ids
}

// Definitions describes the registered experiments for Studio and other tools.
func Definitions() []scenario.Definition {
	definitions := make([]scenario.Definition, 0, len(experimentNames))
	for _, experiment := range experimentNames {
		definition := scenario.Definition{
			SchemaVersion: scenario.Version, ID: experiment.id, Name: experiment.name,
			RuntimeMode: "durable-mesh", Profile: "generic", Timeout: experimentTimeout,
			Requires: []string{"managed-runtime", "durable-store"},
		}
		if experiment.id == DurableHandoff {
			definition.Description = "Move an entity between real Workers and compare its native stages, Trace and durable receipts."
			definition.Tags = []string{"migration"}
		}
		if experiment.id == GatewayRecovery || experiment.id == ObserverHandoff {
			definition.Profile = "mmo"
			definition.Requires = append(definition.Requires, "gateway")
		}
		if experiment.id == ObserverHandoff {
			definition.Description = "Reconfigure a real scoped Debug Observer during TargetReady, then verify committed membership and cleanup."
			definition.Tags = []string{"aoi", "debug-observer", "migration"}
			definition.Requires = append(definition.Requires, v1.DebugObserversQuery, v1.DebugObserverEventQuery, v1.DebugObserverControlAction)
		}
		if experiment.id == FixedMeshCoverage {
			definition.RuntimeMode = "mesh"
			definition.Requires = []string{"managed-runtime", v1.WorkerSpatialTilesQuery}
			definition.Tags = []string{"spatial-tiles", "coverage"}
			definition.Description = "Stop an isolated fixed-ownership Worker and verify partial coverage through a real restart."
		}
		definitions = append(definitions, definition)
	}
	return definitions
}

func (b Binaries) Definitions() []scenario.Definition {
	return slices.DeleteFunc(Definitions(), func(entry scenario.Definition) bool {
		return (entry.ID == GatewayRecovery || entry.ID == ObserverHandoff) && !b.hasGateway
	})
}

func (b Binaries) Experiments() []string {
	ids := make([]string, 0, len(experimentNames))
	for _, definition := range b.Definitions() {
		ids = append(ids, definition.ID)
	}
	return ids
}

const (
	checkpointCommand = "chaos-checkpoint"
	experimentTimeout = 35 * time.Second
	MaxProcessEvents  = 32
)

// ProcessEvent reports a child process owned by one experiment. Its ordinal
// distinguishes restarts without exposing operating system process IDs.
type ProcessEvent struct {
	Ordinal  int       `json:"ordinal"`
	Role     string    `json:"role"`
	State    string    `json:"state"`
	At       time.Time `json:"at"`
	ExitCode *int      `json:"exitCode,omitempty"`
}

// ProcessHistory records bounded child lifecycle events and can be read while
// an experiment is running.
type ProcessHistory struct {
	mu      sync.Mutex
	events  []ProcessEvent
	dropped int
}

func (h *ProcessHistory) Record(event ProcessEvent) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.events) == MaxProcessEvents {
		copy(h.events, h.events[1:])
		h.events = h.events[:MaxProcessEvents-1]
		h.dropped++
	}
	h.events = append(h.events, event)
}

func (h *ProcessHistory) Snapshot() ([]ProcessEvent, int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.events), h.dropped
}

// WithProcessHistory attaches a journal for one execution. Callers can read
// this journal before the final report is available.
func (b Binaries) WithProcessHistory(history *ProcessHistory) Binaries {
	b.processHistory = history
	return b
}

type RecoveryReport struct {
	scenario.Report
	Worker               foundation.NodeID         `json:"worker"`
	BeforeEpoch          foundation.Epoch          `json:"beforeEpoch,string,omitempty"`
	AfterEpoch           foundation.Epoch          `json:"afterEpoch,string,omitempty"`
	StoppedAt            *time.Time                `json:"stoppedAt,omitempty"`
	DetectedAt           *time.Time                `json:"detectedAt,omitempty"`
	RecoveredAt          *time.Time                `json:"recoveredAt,omitempty"`
	DetectionNS          uint64                    `json:"detectionNs,string,omitempty"`
	OutageNS             uint64                    `json:"outageNs,string,omitempty"`
	OutageScope          string                    `json:"outageScope,omitempty"`
	RecoveryNS           uint64                    `json:"recoveryNs,string,omitempty"`
	ObservedGaps         []string                  `json:"observedGaps,omitempty"`
	StorageBefore        *v1.StorageReport         `json:"storageBefore,omitempty"`
	StorageDuring        *v1.StorageReport         `json:"storageDuring,omitempty"`
	MigrationReadyAt     *time.Time                `json:"migrationReadyAt,omitempty"`
	MigrationID          string                    `json:"migrationId,omitempty"`
	StorageAfter         *v1.StorageReport         `json:"storageAfter,omitempty"`
	Standby              *v1.TopologyNode          `json:"standbyBeforeFailure,omitempty"`
	TopologyVersion      uint64                    `json:"topologyVersion,string,omitempty"`
	Topology             []TopologySample          `json:"topology,omitempty"`
	GatewaySession       *GatewaySessionReport     `json:"gatewaySession,omitempty"`
	ManagementRecovery   *ManagementRecoveryReport `json:"managementRecovery,omitempty"`
	Survivor             *v1.TopologyNode          `json:"survivingWorker,omitempty"`
	Recovered            *v1.TopologyNode          `json:"recoveredWorker,omitempty"`
	Link                 *LinkReport               `json:"link,omitempty"`
	FailureTrace         *v1.TraceReport           `json:"failureTrace,omitempty"`
	ProcessEvents        []ProcessEvent            `json:"processEvents,omitempty"`
	ProcessEventsDropped int                       `json:"processEventsDropped,omitempty"`
	StopReason           string                    `json:"stopReason,omitempty"`
}

// VerificationReport includes the retained Trace in the common scenario
// report consumed by Test Lab, CLI, and CI.
func (r RecoveryReport) VerificationReport() scenario.Report {
	report := r.Report
	if report.Evidence != nil {
		evidence := *report.Evidence
		if r.FailureTrace != nil {
			evidence.Traces = []v1.TraceReport{*r.FailureTrace}
		}
		if r.GatewaySession != nil {
			evidence.Measurements = r.GatewaySession.measurements()
		}
		if r.ManagementRecovery != nil {
			evidence.Measurements = r.ManagementRecovery.measurements()
		}
		report.Evidence = &evidence
	}
	return report
}

func (b Binaries) RunWorkerRecovery(ctx context.Context, notify func(scenario.StepResult)) RecoveryReport {
	return b.Run(ctx, WorkerRecovery, notify)
}

func (b Binaries) Run(ctx context.Context, id string, notify func(scenario.StepResult)) RecoveryReport {
	ctx, cancel := context.WithTimeout(ctx, experimentTimeout)
	defer cancel()
	if b.processHistory == nil {
		b.processHistory = &ProcessHistory{}
	}
	recovery := recoveryRun{binaries: b, result: RecoveryReport{Worker: "west"},
		standby: id == StandbyTakeover || id == GatewayRecovery, retainTraces: id == StorageRecovery}
	storage := storageRun{recoveryRun: &recovery}
	migration := migrationRun{recoveryRun: &recovery}
	handoff := handoffRun{recoveryRun: &recovery}
	link := linkRun{recoveryRun: &recovery}
	gateway := gatewayRun{recoveryRun: &recovery}
	observer := observerHandoffRun{recoveryRun: &recovery}
	coverage := fixedCoverageRun{recoveryRun: &recovery}
	executions := map[string]func() scenario.Execution{
		WorkerRecovery: recovery.execution, StandbyTakeover: recovery.execution, StorageRecovery: storage.execution,
		MigrationFailure: migration.execution, DurableHandoff: handoff.execution,
		LinkRecovery: link.execution, GatewayRecovery: gateway.execution, ObserverHandoff: observer.execution,
		FixedMeshCoverage: coverage.execution,
	}
	definitions := Definitions()
	entries := make([]scenario.Entry, 0, len(definitions))
	for _, definition := range definitions {
		entries = append(entries, scenario.Entry{Definition: definition, NewExecution: func() scenario.Execution {
			return recovery.withTopology(definition.ID, executions[definition.ID]())
		}})
	}
	registry, err := scenario.NewRegistry(entries...)
	if err != nil {
		panic(err) // These registrations are defined entirely in this package.
	}
	recovery.result.Report = registry.RunWithUpdates(ctx, id, notify)
	recovery.result.recordOutageScope(id)
	recovery.result.ProcessEvents, recovery.result.ProcessEventsDropped = b.processHistory.Snapshot()
	if !recovery.result.Passed {
		switch {
		case errors.Is(ctx.Err(), context.DeadlineExceeded):
			recovery.result.StopReason = "deadline_exceeded"
		case errors.Is(ctx.Err(), context.Canceled):
			recovery.result.StopReason = "cancelled"
		}
	}
	return recovery.result
}

func (r *RecoveryReport) recordOutageScope(experiment string) {
	if r.StoppedAt == nil {
		return
	}
	switch experiment {
	case WorkerRecovery:
		r.OutageScope = "worker-state"
	case StandbyTakeover:
		r.OutageScope = "standby-authority"
	case StorageRecovery:
		r.OutageScope = "durable-write"
	case MigrationFailure:
		r.OutageScope = "handoff-commit"
	case LinkRecovery:
		r.OutageScope = "worker-command-link"
	case GatewayRecovery:
		r.OutageScope = "gateway-session"
	}
	if r.RecoveredAt != nil && r.DetectedAt != nil && r.OutageNS >= r.DetectionNS {
		r.RecoveryNS = r.OutageNS - r.DetectionNS
	}
}

type recoveryRun struct {
	binaries         Binaries
	cluster          *cluster
	target           *workerNode
	standby          bool
	retainTraces     bool
	original         authority.Record
	store            *authority.Store
	result           RecoveryReport
	evidence         *scenario.RuntimeEvidence
	caps             v1.Capabilities
	entity           foundation.EntityID
	receipt          v1.Receipt
	command          mesh.CommandRequest
	timer            mesh.TimerRequest
	cursor           v1.EventCursor
	stopped          time.Time
	snapshotBeforeAt time.Time
}

func (r *recoveryRun) execution() scenario.Execution {
	steps := []scenario.Step{
		{ID: "environment", Name: "start isolated etcd, Coordinator and Workers", Kind: scenario.Setup, Execute: r.start},
		{ID: "checkpoint", Name: "commit entity state and record a receipt", Kind: scenario.Command, Execute: r.checkpoint},
		{ID: "schedule-timer", Name: "schedule and confirm a durable timer before failure", Kind: scenario.Command, Execute: r.scheduleTimer},
	}
	if r.standby {
		steps = append(steps, scenario.Step{ID: "standby", Name: "start the registered Standby and verify its idle role",
			Kind: scenario.Setup, Execute: r.startStandby})
	}
	crash := r.crash
	if !r.standby {
		crash = r.crashWithObservation
	}
	steps = append(steps,
		scenario.Step{ID: "kill-worker", Name: "crash the managed west Worker", Kind: scenario.Command, Execute: crash},
		scenario.Step{ID: "outage", Name: "observe loss and confirm the surviving Worker", Kind: scenario.AssertionStep, Execute: r.checkOutage},
		scenario.Step{ID: "retry-during-outage", Name: "replay the committed command through the surviving Worker",
			Kind: scenario.Command, Execute: r.retryDuringOutage},
	)
	if r.standby {
		steps = append(steps, scenario.Step{ID: "takeover", Name: "wait for canonical Standby ownership and a new fence",
			Kind: scenario.Await, Execute: r.waitPromotion})
	} else {
		steps = append(steps, scenario.Step{ID: "restart", Name: "restart the same managed Worker", Kind: scenario.Command, Execute: r.restart})
	}
	steps = append(steps, scenario.Step{ID: "recover", Name: "verify recovered identity, state, epoch and receipt",
		Kind: scenario.AssertionStep, Execute: r.recover})
	if r.standby {
		steps = append(steps,
			scenario.Step{ID: "takeover-events", Name: "match native loss and takeover events to the durable topology",
				Kind: scenario.AssertionStep, Execute: r.checkPromotionEvents},
			scenario.Step{ID: "fencing", Name: "reject the former primary's stale authority at the real Worker",
				Kind: scenario.AssertionStep, Execute: r.checkFencing},
		)
	} else {
		steps = append(steps, scenario.Step{ID: "resync", Name: "verify the event generation changed and recovery is observable",
			Kind: scenario.AssertionStep, Execute: r.checkEvents})
	}
	steps = append(steps, scenario.Step{ID: "timer-fired", Name: "verify the recovered timer produces one acknowledged state update",
		Kind: scenario.AssertionStep, Execute: r.checkTimerFire})
	return scenario.Execution{
		Steps: steps,
		InstanceID: func() string {
			if r.cluster == nil {
				return ""
			}
			return r.cluster.id
		},
		Evidence: func() *scenario.RuntimeEvidence { return r.evidence },
		Cleanup: func(context.Context) error {
			if r.cluster != nil {
				return r.cluster.close()
			}
			return nil
		},
	}
}

func (r *recoveryRun) start(ctx context.Context) error {
	if r.binaries.dir == "" {
		return fmt.Errorf("%w: sandbox binaries", scenario.ErrUnsupported)
	}
	c, err := newCluster(ctx, r.binaries, r.standby)
	if err != nil {
		return err
	}
	r.cluster, r.target = c, &c.west
	c.retainTraces = r.retainTraces
	r.evidence = &scenario.RuntimeEvidence{WorldID: c.config.World, SpaceID: c.config.Space}
	return c.startServices(ctx)
}

func (r *recoveryRun) checkpoint(ctx context.Context) error {
	c := r.cluster
	caps, err := c.west.client.Capabilities(ctx)
	if err != nil {
		return err
	}
	r.caps = caps
	var authority mesh.Authority
	spec := entity.Spec{Kind: "chaos-checkpoint", Position: foundation.Vec2{X: -8}}
	game := "http://" + c.west.gameAddr
	if err := mesh.Call(ctx, c.http, game, "/v1/spawn", c.config.ClientToken, spec, &authority); err != nil {
		return err
	}
	r.entity, r.evidence.EntityID = authority.Entity, authority.Entity
	r.command = mesh.CommandRequest{ID: checkpointCommand, Command: entity.Command{
		Target: r.entity, Kind: entity.Move, Vector: foundation.Vec2{X: -6},
	}}
	if err := mesh.Call(ctx, c.http, game, "/v2/command", c.config.ClientToken, r.command, &authority); err != nil {
		return err
	}
	r.result.BeforeEpoch = authority.Epoch
	r.receipt, err = c.west.client.Receipt(ctx, c.config.World, c.config.Space, r.entity, checkpointCommand)
	if err != nil {
		return err
	}
	if !r.receipt.Found || r.receipt.Revision == 0 || r.receipt.Epoch != authority.Epoch {
		return errors.New("missing acknowledged durable command receipt")
	}
	page, err := c.west.client.Events(ctx, r.query(""))
	if err != nil {
		return err
	}
	if len(page.Gap) != 0 || page.More || page.Next.Generation == "" {
		return errors.New("incomplete source event window before crash")
	}
	r.cursor = page.Next
	return nil
}

func (r *recoveryRun) crash(ctx context.Context) error {
	if err := r.cluster.west.process.crash(ctx); err != nil {
		return err
	}
	r.stopped = time.Now()
	now := r.stopped.UTC()
	r.result.StoppedAt = &now
	return nil
}

func (r *recoveryRun) checkOutage(ctx context.Context) error {
	c := r.cluster
	if _, err := c.west.client.Capabilities(ctx); !errors.Is(err, v1.ErrUnavailable) {
		return fmt.Errorf("expected the stopped Worker to be unavailable: %v", err)
	}
	now := time.Now()
	r.result.DetectionNS = uint64(now.Sub(r.stopped))
	detected := now.UTC()
	r.result.DetectedAt = &detected
	if r.result.ManagementRecovery != nil {
		if _, err := c.west.client.Snapshot(ctx, r.snapshotQuery()); !errors.Is(err, v1.ErrUnavailable) {
			return fmt.Errorf("old Management Snapshot endpoint returned an unexpected result: %v", err)
		}
		r.result.ManagementRecovery.SnapshotUnavailable = true
	}
	topology, err := c.east.client.Topology(ctx, c.config.World, c.config.Space)
	if err != nil {
		return err
	}
	alive := topology.Nodes[0]
	if alive.ID != c.east.id || alive.Ready == nil || !*alive.Ready {
		return errors.New("the surviving Worker did not report readiness")
	}
	r.result.Survivor = &alive
	entity, err := c.east.client.Entity(ctx, c.config.World, c.config.Space, r.entity)
	if err != nil {
		return err
	}
	if entity.AuthorityWorker != c.west.id || !r.timerPending(entity) {
		return errors.New("the surviving Worker could not inspect the pending durable timer")
	}
	return nil
}

func (r *recoveryRun) restart(ctx context.Context) error {
	c := r.cluster
	if err := c.startWorker(&c.west); err != nil {
		return err
	}
	return c.wait(ctx, c.west.process, func(ctx context.Context) error {
		return c.checkWorker(ctx, &c.west)
	})
}

func (r *recoveryRun) recover(ctx context.Context) error {
	c := r.cluster
	return c.wait(ctx, r.target.process, func(probe context.Context) error {
		current, err := r.target.client.Entity(probe, c.config.World, c.config.Space, r.entity)
		if err != nil {
			return err
		}
		if current.ID != r.entity || current.Position.X != -6 ||
			current.AuthorityWorker != r.target.id || current.Epoch != r.result.BeforeEpoch+1 {
			return fmt.Errorf("durable state after restart is inconsistent at epoch %d", current.Epoch)
		}
		receipt, err := r.target.client.Receipt(probe, c.config.World, c.config.Space, r.entity, checkpointCommand)
		if err != nil {
			return err
		}
		if !receipt.SameOutcome(r.receipt) {
			return errors.New("original command receipt changed across restart")
		}
		topology, err := r.target.client.Topology(probe, c.config.World, c.config.Space)
		if err != nil {
			return err
		}
		node := topology.Nodes[0]
		if node.InstanceID == r.caps.InstanceID || node.ID != r.target.id || node.Ready == nil || !*node.Ready {
			return errors.New("no new serving Worker instance")
		}
		r.result.AfterEpoch = current.Epoch
		now := time.Now()
		r.result.OutageNS = uint64(now.Sub(r.stopped))
		recovered := now.UTC()
		r.result.RecoveredAt, r.result.Recovered = &recovered, &node
		return nil
	})
}

func (r *recoveryRun) checkEvents(ctx context.Context) error {
	c := r.cluster
	return c.wait(ctx, c.west.process, func(probe context.Context) error {
		query := r.query(runtimeevents.Recovered)
		query.After = r.cursor
		reset, err := observeFirst(probe, c.west.client, query)
		if err != nil {
			return err
		}
		if reset.Next.Generation == r.cursor.Generation || !slices.Contains(reset.Gap, "generation_changed") {
			return errors.New("expected a new event generation after Worker restart")
		}
		query.After = v1.EventCursor{}
		page, err := observeFirst(probe, c.west.client, query)
		if err != nil {
			return err
		}
		if len(page.Gap) != 0 || page.More || len(page.Events) != 1 {
			return errors.New("expected one complete native persistence recovery event")
		}
		event := page.Events[0]
		payload, ok := event.Payload.(map[string]any)
		if !ok || payload["previousEpoch"] != strconv.FormatUint(uint64(r.result.BeforeEpoch), 10) ||
			event.EventOrigin != v1.NativeRuntimeEvent || event.Epoch != r.result.AfterEpoch ||
			event.SourceGeneration != page.Next.Generation {
			return errors.New("native recovery event differs from recovered authority")
		}
		if err := r.verifyManagementResync(probe, page.Next.Generation, reset.Gap); err != nil {
			return err
		}
		r.evidence.Events = append(r.evidence.Events, event)
		return nil
	})
}

func (r *recoveryRun) query(kind string) v1.EventQuery {
	return v1.EventQuery{World: r.cluster.config.World, Space: r.cluster.config.Space, Entity: r.entity, Worker: r.target.id, Type: kind}
}
