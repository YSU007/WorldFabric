package sandbox

import (
	"context"
	"crypto/rand"
	"encoding/csv"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/workload"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

var ErrLoadConfig = errors.New("invalid managed Mesh load configuration")

const MeshLoadTimeout = 55 * time.Second

type MeshLoadConfig struct {
	Workers         int    `json:"workers"`
	Entities        int    `json:"entities"`
	Movers          int    `json:"movers"`
	Observers       int    `json:"observers"`
	AOIRadius       int    `json:"aoiRadius"`
	CellLayout      string `json:"cellLayout"`
	Distribution    string `json:"distribution"`
	DurationMS      int    `json:"durationMs"`
	InputIntervalMS int    `json:"inputIntervalMs"`
	Seed            int64  `json:"seed"`
}

func DefaultMeshLoadConfig() MeshLoadConfig {
	return MeshLoadConfig{Workers: 2, Entities: 1000, Movers: 8, Observers: 2, AOIRadius: 24,
		CellLayout: "striped", Distribution: "walk", DurationMS: 4000, InputIntervalMS: 500, Seed: 1}
}

func (c MeshLoadConfig) Validate() error {
	switch c.Workers {
	case 1, 2, 4, 8:
	default:
		return ErrLoadConfig
	}
	if (c.Entities != 1000 && c.Entities != 10_000) || c.Movers < 1 || c.Movers > 64 ||
		c.Observers < 1 || c.Observers > 32 || c.AOIRadius < 8 || c.AOIRadius > 64 ||
		(c.CellLayout != "striped" && c.CellLayout != "grid") ||
		(c.Distribution != "walk" && c.Distribution != "hotspot" && c.Distribution != "cross-all") ||
		(c.Distribution == "cross-all" && c.Workers < 2) ||
		c.DurationMS < 1000 || c.DurationMS > 12_000 || c.InputIntervalMS < 250 || c.InputIntervalMS > 2000 ||
		c.DurationMS%c.InputIntervalMS != 0 || c.DurationMS/c.InputIntervalMS < 2 ||
		c.Seed < -1<<31 || c.Seed > (1<<31)-1 {
		return ErrLoadConfig
	}
	return nil
}

type MeshLoadProgress struct {
	Stage           string `json:"stage"`
	WorkersReady    int    `json:"workersReady"`
	RoundsCompleted int    `json:"roundsCompleted"`
	RoundsRequested int    `json:"roundsRequested"`
}

// MeshLoadWorkload uses decimal strings for values that can exceed
// JavaScript's exact integer range in the Studio API and exported JSON.
type MeshLoadWorkload struct {
	workload.Report
	StartedUnixNS           int64 `json:"workload_started_unix_ns,omitempty,string"`
	EndedUnixNS             int64 `json:"workload_ended_unix_ns,omitempty,string"`
	SetupProjectionRevision int64 `json:"mmo_setup_projection_revision,omitempty,string"`
}

type MeshLoadReport struct {
	Version              string             `json:"version"`
	RuntimeMode          string             `json:"runtimeMode"`
	WorldID              foundation.WorldID `json:"worldId,omitempty"`
	SpaceID              foundation.SpaceID `json:"spaceId,omitempty"`
	Config               MeshLoadConfig     `json:"config"`
	Topology             *v1.TopologyReport `json:"topology,omitempty"`
	Workload             MeshLoadWorkload   `json:"workload"`
	ProcessEvents        []ProcessEvent     `json:"processEvents,omitempty"`
	ProcessEventsDropped int                `json:"processEventsDropped,omitempty"`
	CleanedUp            bool               `json:"cleanedUp"`
	Passed               bool               `json:"passed"`
}

// RunMeshLoad creates a fresh persistent cluster and uses the same workload
// runner as the standalone Bot. Only its own managed processes are addressed.
func (b Binaries) RunMeshLoad(ctx context.Context, config MeshLoadConfig, notify func(MeshLoadProgress)) (out MeshLoadReport, err error) {
	out = MeshLoadReport{Version: v1.Version, RuntimeMode: "durable-mesh", Config: config}
	if err := config.Validate(); err != nil {
		return out, err
	}
	if b.dir == "" {
		return out, errors.New("managed Mesh binaries are unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, MeshLoadTimeout)
	defer cancel()
	progress := MeshLoadProgress{Stage: "provisioning", RoundsRequested: config.DurationMS / config.InputIntervalMS}
	publish := func() {
		if notify != nil {
			notify(progress)
		}
	}
	publish()
	history := b.processHistory
	if history == nil {
		history = &ProcessHistory{}
		b = b.WithProcessHistory(history)
	}
	var nodes []*workerNode
	c, err := newIsolatedCluster(ctx, b, "worldfabric-mesh-load-", func(c *cluster, secret, token string) error {
		var err error
		nodes, err = c.configureLoad(config, secret, token)
		return err
	})
	if err != nil {
		return out, err
	}
	defer func() {
		cleanup := c.close()
		out.CleanedUp = cleanup == nil
		out.ProcessEvents, out.ProcessEventsDropped = history.Snapshot()
		err = errors.Join(err, cleanup)
		out.Passed = err == nil
	}()
	out.WorldID, out.SpaceID = c.config.World, c.config.Space
	if err := c.startWorkerGroup(ctx, nodes); err != nil {
		return out, err
	}
	progress.WorkersReady, progress.Stage = len(nodes), "seeding"
	publish()
	topology, err := c.loadTopology(ctx, nodes)
	if err != nil {
		return out, err
	}
	out.Topology = &topology
	endpoints := make([]string, 0, len(nodes))
	for _, node := range nodes {
		endpoints = append(endpoints, "http://"+node.gameAddr)
	}
	run, err := workload.Run(ctx, workload.Config{
		Scenario: "mmo", Distribution: config.Distribution, Entities: config.Entities, Movers: config.Movers,
		Observers: config.Observers, MMOAOIRadius: float64(config.AOIRadius), BatchAOI: true, Parallelism: 8,
		Duration: time.Duration(config.DurationMS) * time.Millisecond, RoundInterval: time.Duration(config.InputIntervalMS) * time.Millisecond,
		Seed: config.Seed, MeshPath: c.configPath, Worlds: endpoints, MMOSetupSpawnBatch: true,
		WorkloadStarted: func(time.Time) error {
			progress.Stage = "measuring"
			publish()
			return ctx.Err()
		},
		WorkloadRoundComplete: func(completed int) {
			progress.RoundsCompleted = completed
			publish()
		},
	})
	out.Workload = MeshLoadWorkload{Report: run, StartedUnixNS: run.WorkloadStartedUnixNS,
		EndedUnixNS: run.WorkloadEndedUnixNS, SetupProjectionRevision: run.MMOSetupProjectionRevision}
	if err != nil {
		return out, err
	}
	progress.Stage = "verifying"
	publish()
	for _, child := range c.processes {
		select {
		case <-child.done:
			return out, fmt.Errorf("managed %s exited during the benchmark", child.role)
		default:
		}
	}

	return out, validateMeshLoadReport(out)
}

func (c *cluster) loadTopology(ctx context.Context, nodes []*workerNode) (v1.TopologyReport, error) {
	var out v1.TopologyReport
	for i, node := range nodes {
		topology, err := node.client.Topology(ctx, c.config.World, c.config.Space)
		if err != nil {
			return out, err
		}
		if topology.AssignmentSource != "durable" || !sameLoadLayout(topology.Cells, c.config.Assignments) ||
			len(topology.Nodes) != 1 || topology.Nodes[0].ID != node.id ||
			topology.Nodes[0].Ready == nil || !*topology.Nodes[0].Ready {
			return out, errors.New("managed Mesh reported a different active layout or Worker")
		}
		if i == 0 {
			out = topology
			continue
		}
		if out.TopologyVersion != topology.TopologyVersion {
			return out, errors.New("managed Mesh Workers disagree on the layout version")
		}
		out.Nodes = append(out.Nodes, topology.Nodes...)
		out.ObservedRPC = append(out.ObservedRPC, topology.ObservedRPC...)
	}
	return out, nil
}

func sameLoadLayout(actual []v1.Cell, expected []mesh.Assignment) bool {
	if len(actual) != len(expected) {
		return false
	}
	for _, assignment := range expected {
		if !slices.ContainsFunc(actual, func(cell v1.Cell) bool {
			return cell.ID == assignment.Cell && cell.Worker == assignment.Node && cell.Bounds == assignment.Bounds
		}) {
			return false
		}
	}
	return true
}

func validateMeshLoadReport(report MeshLoadReport) error {
	config, run := report.Config, report.Workload
	expected := config.DurationMS / config.InputIntervalMS
	schedule := run.RoundSchedule
	input := run.Workload.Operations["input"]
	observe := run.Workload.Operations["observe"]
	if run.Backend != "mesh" || run.WorldNodes != config.Workers || run.Spawned != config.Entities ||
		run.RoundsRequested != expected || run.RoundsCompleted != expected || schedule == nil ||
		schedule.OverranSlot != 0 || schedule.Missed != 0 || schedule.Interrupted != 0 ||
		input.Attempts != uint64(expected*config.Movers) || input.Errors != 0 ||
		observe.Attempts != uint64(expected*config.Observers) || observe.Errors != 0 || run.VisibleItems == 0 {
		return fmt.Errorf("managed Mesh missed the workload contract: workers=%d entities=%d rounds=%d/%d inputs=%d observes=%d",
			run.WorldNodes, run.Spawned, run.RoundsCompleted, expected, input.Attempts, observe.Attempts)
	}
	return nil
}

func (c *cluster) configureLoad(config MeshLoadConfig, secret, token string) ([]*workerNode, error) {
	var admin [16]byte
	if _, err := rand.Read(admin[:]); err != nil {
		return nil, err
	}
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 512, Y: 512}}
	c.config = mesh.Config{
		World: foundation.WorldID("mesh-load-" + c.id), Space: "overworld", Bounds: bounds,
		Secret: secret, ClientToken: token, AdminToken: hex.EncodeToString(admin[:]),
		ChunkSize: 16, IndexSize: 8, TickInterval: 50 * time.Millisecond, EventLimit: 128,
		HistoryLimit: 64, CacheLimit: 256, CacheMaxAge: 100 * time.Millisecond,
		DurableStickyOwnership: true, ScopedWorkIndex: true, RevisionedWorkIndex: true, DurableSetupSpawnBatch: true,
		ReplicaSpatialIndex: true, ReplicaSupplierSnapshot: true, ReplicaSupplierSnapshotDelta: true,
	}
	return c.configureWorkerGroup(config.Workers, config.CellLayout)
}

// configureWorkerGroup assigns one rectangular Cell per Worker while allowing
// non-square worlds and origins outside the positive quadrant.
func (c *cluster) configureWorkerGroup(workers int, layout string) ([]*workerNode, error) {
	addresses, err := c.reserveAddresses(3 + workers*2)
	if err != nil {
		return nil, err
	}
	c.storageAddr, c.peerAddr, c.directoryAddr = addresses[0], addresses[1], addresses[2]
	c.config.StoreEndpoints = []string{"http://" + c.storageAddr}
	columns, rows := workers, 1
	if layout == "grid" && workers >= 4 {
		columns, rows = workers/2, 2
	}
	bounds := c.config.Bounds
	point := func(column, row int) foundation.Vec2 {
		x := bounds.Min.X + (bounds.Max.X-bounds.Min.X)*float64(column)/float64(columns)
		y := bounds.Min.Y + (bounds.Max.Y-bounds.Min.Y)*float64(row)/float64(rows)
		if column == columns {
			x = bounds.Max.X
		}
		if row == rows {
			y = bounds.Max.Y
		}
		return foundation.Vec2{X: x, Y: y}
	}
	nodes := make([]*workerNode, 0, workers)
	for i := range workers {
		x, y := i%columns, i/columns
		node := foundation.NodeID(fmt.Sprintf("node-%d", i))
		c.config.Assignments = append(c.config.Assignments, mesh.Assignment{
			Cell: foundation.CellID(fmt.Sprintf("cell-%d", i)), Node: node,
			Bounds: foundation.Bounds{Min: point(x, y), Max: point(x+1, y+1)},
		})
		nodes = append(nodes, &workerNode{id: node, gameAddr: addresses[3+i*2], managementAddr: addresses[4+i*2]})
	}
	if err := c.writeMeshConfig(); err != nil {
		return nil, err
	}
	return nodes, c.connectManagement(nodes)
}

func (r MeshLoadReport) WriteCSV(destination io.Writer) error {
	writer := csv.NewWriter(destination)
	if err := writer.Write([]string{"phase", "operation", "attempts", "errors", "p50_ns", "p95_ns", "p99_ns"}); err != nil {
		return err
	}
	for _, phase := range []struct {
		name string
		data workload.Phase
	}{{"setup", r.Workload.Setup}, {"workload", r.Workload.Workload}} {
		for _, key := range slices.Sorted(maps.Keys(phase.data.Operations)) {
			sample := phase.data.Operations[key]
			stats := sample.LatencyNS
			if err := writer.Write([]string{phase.name, key, strconv.FormatUint(sample.Attempts, 10),
				strconv.FormatUint(sample.Errors, 10), strconv.FormatInt(stats.P50, 10),
				strconv.FormatInt(stats.P95, 10), strconv.FormatInt(stats.P99, 10)}); err != nil {
				return err
			}
		}
	}
	writer.Flush()
	return writer.Error()
}
