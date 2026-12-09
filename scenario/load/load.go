// Package load measures an isolated WorldFabric Runtime and its Management API.
package load

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"runtime"
	"slices"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	v1 "distributed_world_engine/management/v1"
)

const (
	RuntimeOnly                                       = "runtime-only"
	ManagementIdle                                    = "management-idle"
	ManagementLive                                    = "management-live"
	StudioIdle                                        = "studio-idle"
	StudioStream                                      = "studio-stream"
	RuntimeSpatial                                    = "runtime-spatial-index"
	ManagementTiles                                   = "management-global-tiles"
	StudioTiles                                       = "studio-global-tiles"
	StudioTileStream                                  = "studio-global-tile-stream"
	StudioCombinedObservation                         = "studio-combined-observation"
	RuntimeDebugObservation                           = "runtime-debug-observer"
	RuntimeDebugConfiguration                         = "runtime-debug-configuration"
	RuntimeManagedDebugObservation                    = "runtime-managed-debug-observer"
	ClusteredLayout                                   = "clustered"
	MillionEntities                                   = 1_000_000
	TenMillionEntities                                = 10_000_000
	WorldID                        foundation.WorldID = "bench-world"
	SpaceID                        foundation.SpaceID = "bench-space"
	TickInterval                                      = 50 * time.Millisecond
	entitiesPerTile                                   = 1000
	tileWidth                                         = 1024
)

var ErrConfig = errors.New("invalid local load configuration")

type Config struct {
	Entities   int    `json:"entities"`
	Visible    int    `json:"visible"`
	Movers     int    `json:"movers"`
	Consumers  int    `json:"consumers"`
	Observers  int    `json:"observers,omitempty"`
	AOIRadius  int    `json:"aoiRadius,omitempty"`
	DurationMS int    `json:"durationMs"`
	IntervalMS int    `json:"intervalMs"`
	Seed       int64  `json:"seed"`
	Layout     string `json:"layout,omitempty"`

	allowMillion         bool
	allowTenMillion      bool
	spatialTiles         uint8
	aggregatePhases      bool
	observerPhases       bool
	managedObserverPhase bool
	debugObserver        bool
	combinedObservation  bool
}

func DefaultConfig() Config {
	return Config{Entities: 1000, Visible: 100, Movers: 100, Consumers: 1, DurationMS: 2000, IntervalMS: 250, Seed: 1}
}

// ForMillionEntityRun explicitly opts into the optional local benchmark.
// The opt-in is in-process only and is never read from a request.
func (c Config) ForMillionEntityRun() (Config, error) {
	if c.Entities != MillionEntities {
		return Config{}, ErrConfig
	}
	c.allowMillion = true
	return c, c.Validate()
}

// ForTenMillionGlobalFixture opts into the stationary hierarchical browser
// fixture only. HTTP input and multi-phase benchmarks cannot opt in.
func (c Config) ForTenMillionGlobalFixture() (Config, error) {
	if c.Entities != TenMillionEntities {
		return Config{}, ErrConfig
	}
	c.allowTenMillion = true
	return c, c.Validate()
}

// WithSpatialObservation enables the production tile index for a local benchmark.
func (c Config) WithSpatialObservation() Config {
	c.spatialTiles = 8
	return c
}

// WithAggregatePhases compares the same world with the index off and on,
// then measures global tile reads through Management and, when attached, Studio.
func (c Config) WithAggregatePhases() Config {
	c.aggregatePhases = true
	return c
}

// WithObserverPhases adds Runtime Debug Observer sampling and configuration.
func (c Config) WithObserverPhases() Config {
	c.observerPhases = true
	return c
}

// WithManagedObserverPhase adds a comparison with the bounded Management scheduler.
func (c Config) WithManagedObserverPhase() Config {
	c.managedObserverPhase = true
	return c
}

// WithCombinedObservation also enables the individual phases used for comparison.
func (c Config) WithCombinedObservation() Config {
	c = c.WithAggregatePhases().WithObserverPhases()
	c.combinedObservation = true
	return c
}

func (c Config) Validate() error {
	switch c.Entities {
	case 1000, 10000, 100000:
	case MillionEntities:
		if !c.allowMillion {
			return ErrConfig
		}
	case TenMillionEntities:
		if !c.allowTenMillion || c.spatialTiles == 0 || c.Movers != 0 || c.Observers != 0 ||
			c.Layout != "" || c.aggregatePhases || c.observerPhases || c.managedObserverPhase {
			return ErrConfig
		}
	default:
		return ErrConfig
	}
	if c.combinedObservation && c.Visible > v1.MaxViewport && c.Layout != ClusteredLayout {
		return fmt.Errorf("%w: combined observation needs a supported live viewport", ErrConfig)
	}
	if c.observerPhases && c.IntervalMS >= (c.DurationMS+1)/2 {
		return fmt.Errorf("%w: observer phases require duration longer than two sample intervals", ErrConfig)
	}
	if c.managedObserverPhase && max(int(world.MinDebugObserverInterval/time.Millisecond), c.IntervalMS) >= (c.DurationMS+1)/2 {
		return fmt.Errorf("%w: managed observer phase requires more than two periodic intervals", ErrConfig)
	}
	if (c.Visible != 100 && c.Visible != 1000 && c.Visible != 10000) ||
		c.Visible > c.Entities || c.Movers < 0 || c.Movers > min(c.Entities, 10000) ||
		c.Consumers < 1 || c.Consumers > 4 || c.Observers < 0 || c.Observers > MaxObservers ||
		(c.AOIRadius != 0 && (c.AOIRadius < 8 || c.AOIRadius > 64)) || c.DurationMS < 1000 || c.DurationMS > 15000 ||
		c.IntervalMS < 100 || c.IntervalMS > 1000 || c.IntervalMS > c.DurationMS/2 ||
		c.Seed < math.MinInt32 || c.Seed > math.MaxInt32 ||
		(c.Layout != "" && (c.Layout != ClusteredLayout || c.Entities != 100_000 || c.Visible != v1.MaxWideViewport)) {
		return ErrConfig
	}
	return nil
}

type Latency struct {
	Samples int   `json:"samples"`
	P50NS   int64 `json:"p50Ns"`
	P95NS   int64 `json:"p95Ns"`
	P99NS   int64 `json:"p99Ns"`
}

type TileStreamMeasurement struct {
	PayloadBytes          uint64  `json:"payloadBytes"`
	PayloadBytesPerSecond uint64  `json:"payloadBytesPerSecond"`
	Snapshots             int     `json:"snapshots"`
	Deltas                int     `json:"deltas"`
	SampleLag             Latency `json:"sampleLag"`
}

// ProcessPhase records resources from the process hosting this comparison.
type ProcessPhase struct {
	CPUTimeNS        *int64 `json:"cpuTimeNs,omitempty"`
	LifetimePeakRSS  uint64 `json:"lifetimePeakRssBytes,omitempty"`
	AllocatedBytes   uint64 `json:"allocatedBytes"`
	Allocations      uint64 `json:"allocations"`
	GoroutinesBefore int    `json:"goroutinesBefore"`
	GoroutinesAfter  int    `json:"goroutinesAfter"`
}

type Phase struct {
	Mode                 string                 `json:"mode"`
	SetupNS              int64                  `json:"setupNs"`
	ElapsedNS            int64                  `json:"elapsedNs"`
	EngineTicks          int                    `json:"engineTicks"`
	TickSchedulingLag    *Latency               `json:"tickSchedulingLag,omitempty"`
	Process              *ProcessPhase          `json:"process,omitempty"`
	TickLatency          Latency                `json:"tickLatency"`
	ManagementLatency    *Latency               `json:"managementLatency,omitempty"`
	ObservedEntities     *int                   `json:"observedEntities,omitempty"`
	ViewSamples          int                    `json:"viewSamples"`
	TileSamples          int                    `json:"tileSamples,omitempty"`
	SpatialTileDepth     uint8                  `json:"spatialTileDepth,omitempty"`
	TileStream           *TileStreamMeasurement `json:"tileStream,omitempty"`
	PageRequests         int                    `json:"pageRequests"`
	JSONBodyBytes        *uint64                `json:"jsonBodyBytes,omitempty"`
	StreamBytes          *uint64                `json:"streamPayloadBytes,omitempty"`
	StreamBytesPerSecond *uint64                `json:"streamPayloadBytesPerSecond,omitempty"`
	StreamSnapshots      int                    `json:"streamSnapshots,omitempty"`
	ViewportReplacements int                    `json:"viewportReplacements,omitempty"`
	StreamDeltas         int                    `json:"streamDeltas,omitempty"`
	StreamLag            *Latency               `json:"streamSampleLag,omitempty"`
	HeapBeforeBytes      uint64                 `json:"heapBeforeBytes"`
	HeapAfterBytes       uint64                 `json:"heapAfterBytes"`
	DebugObserver        *DebugObserverWork     `json:"debugObserver,omitempty"`
	RuntimeObservers     *ObserverWork          `json:"runtimeObservers,omitempty"`
}

type Report struct {
	Version     string    `json:"version"`
	Runtime     string    `json:"runtime"`
	GOOS        string    `json:"goos"`
	GOARCH      string    `json:"goarch"`
	GoVersion   string    `json:"goVersion"`
	Config      Config    `json:"config"`
	StartedAt   time.Time `json:"startedAt"`
	Phases      []Phase   `json:"phases"`
	Limitations []string  `json:"limitations,omitempty"`
}

// Run starts fresh Worlds for each phase with the same seeded inputs. It uses
// one local Runtime and serves the normal Management HTTP interface.
func Run(ctx context.Context, config Config) (Report, error) {
	return RunWithStream(ctx, config, nil)
}

// StreamClient exposes the normal observation protocol for an independent
// consumer. The measurement package does not construct Studio.
type StreamClient interface {
	Capabilities(context.Context) (v1.Capabilities, error)
	Stream(context.Context, v1.Capabilities, foundation.Bounds, int, func(v1.Frame, int) error) error
}

type aggregateClient interface {
	SpatialTiles(context.Context, v1.Capabilities, v1.TileQuery) (v1.SpatialTilePage, error)
}

type aggregateStreamClient interface {
	WatchSpatialTiles(context.Context, v1.Capabilities, v1.TileQuery, func(v1.SpatialTileFrame, v1.SpatialTilePage, int) error) error
}

type StreamConnector func(context.Context, v1.Backend, time.Duration) (StreamClient, func(), error)

func RunWithStream(ctx context.Context, config Config, connect StreamConnector) (Report, error) {
	return RunTracked(ctx, config, connect, nil)
}

// RunTracked executes the same benchmark and optionally exposes work already
// completed by its actual Tick and observation consumers.
func RunTracked(ctx context.Context, config Config, connect StreamConnector, tracker *Tracker) (Report, error) {
	if config.Entities == TenMillionEntities {
		return Report{}, fmt.Errorf("%w: ten million entities require the stationary hierarchy fixture", ErrConfig)
	}
	if err := config.Validate(); err != nil {
		return Report{}, err
	}
	if config.combinedObservation && connect == nil {
		return Report{}, fmt.Errorf("%w: combined observation requires a Studio transport", ErrConfig)
	}
	report := Report{Version: "v1", Runtime: "in-process", GOOS: runtime.GOOS, GOARCH: runtime.GOARCH,
		GoVersion: runtime.Version(), Config: config, StartedAt: time.Now().UTC(), Phases: []Phase{}}
	modes := []string{RuntimeOnly, ManagementIdle, ManagementLive}
	if connect != nil {
		modes = append(modes, StudioIdle)
		if config.Visible <= v1.MaxViewport || config.Layout == ClusteredLayout {
			modes = append(modes, StudioStream)
		} else {
			report.Limitations = append(report.Limitations, "The selected viewport exceeds the live WebSocket snapshot limit.")
		}
	}
	if config.aggregatePhases {
		modes = append(modes, RuntimeSpatial, ManagementTiles)
		if connect != nil {
			modes = append(modes, StudioTiles, StudioTileStream)
		}
		report.Limitations = append(report.Limitations, "Aggregate phases measure bounded whole-world reads and opted-in Studio NDJSON. Browser rendering is measured separately.")
	}
	if config.observerPhases {
		modes = append(modes, RuntimeDebugObservation, RuntimeDebugConfiguration)
		report.Limitations = append(report.Limitations, "Debug Observer phases use one bounded cursor anchored to the first spawned entity with an explicit fixture visibility policy.")
	}
	if config.managedObserverPhase {
		modes = append(modes, RuntimeManagedDebugObservation)
		report.Limitations = append(report.Limitations, "Managed observer phase includes one Runtime lease and bounded retained reads on the local Management backend. It excludes HTTP and browser rendering.")
	}
	if config.combinedObservation {
		modes = append(modes, StudioCombinedObservation)
		report.Limitations = append(report.Limitations, "Combined observation uses actual Studio WebSocket viewport replacements and simultaneous NDJSON, active Runtime Debug Observer configuration and optional Runtime AOI observers. It excludes browser rendering.")
	}
	for _, mode := range modes {
		workload := config
		workload.debugObserver = mode == RuntimeDebugObservation || mode == RuntimeDebugConfiguration || mode == RuntimeManagedDebugObservation || mode == StudioCombinedObservation
		if mode == RuntimeSpatial || mode == ManagementTiles || mode == StudioTiles || mode == StudioTileStream || mode == StudioCombinedObservation {
			workload = workload.WithSpatialObservation()
		}
		phase, err := measure(ctx, workload, mode, connect, tracker.begin(mode))
		if err != nil {
			return report, fmt.Errorf("%s: %w", mode, err)
		}
		report.Phases = append(report.Phases, phase)
	}
	return report, nil
}

type sampleWorld struct {
	kernel *world.World
	space  *world.Space
	mover  foundation.EntityID
	before foundation.Vec2
}

func createWorld(ctx context.Context, config Config) (sampleWorld, error) {
	clustered := config.Layout == ClusteredLayout
	tileCount := (config.Entities + entitiesPerTile - 1) / entitiesPerTile
	width, height := float64(tileCount*tileWidth), 512.0
	rowHeight := 16.0
	switch {
	case clustered:
		width = 512
	case config.spatialTiles > 0 && !config.aggregatePhases:
		// Use the same camera and Space for all hierarchical comparison scales.
		width, height = float64(MillionEntities/entitiesPerTile*tileWidth), 512_000
		rowHeight = height / (entitiesPerTile / 100)
	}
	stride := width / float64(tileCount)
	columnStride := min(8, stride/100)
	columnPadding := min(2, columnStride/4)
	columnJitter := min(1, columnStride/4)
	var observerLimit uint16
	if config.debugObserver {
		observerLimit = 1
	}
	kernel, err := world.New(world.Config{ID: WorldID, Spaces: []world.SpaceConfig{{
		ID: SpaceID, Cell: "bench-cell", ChunkSize: 32, IndexSize: 8, TickInterval: TickInterval, EventLimit: 32, DebugObserverLimit: observerLimit,
		Bounds: foundation.Bounds{Max: foundation.Vec2{X: width, Y: height}}, SpatialTileDepth: config.spatialTiles,
	}}})
	if err != nil {
		return sampleWorld{}, err
	}
	space, _ := kernel.Space(SpaceID)
	result := sampleWorld{kernel: kernel, space: space}
	random := rand.New(rand.NewSource(config.Seed))
	for i := range config.Entities {
		tile, slot := i/entitiesPerTile, i%entitiesPerTile
		var pos foundation.Vec2
		switch {
		case !clustered:
			pos = foundation.Vec2{
				X: float64(tile)*stride + float64(slot%100)*columnStride + columnPadding + random.Float64()*columnJitter,
				Y: float64(slot/100)*rowHeight + 2 + random.Float64(),
			}
		case i < 10_000:
			pos = foundation.Vec2{X: float64(i%100) + 0.25 + random.Float64()/2, Y: float64(i/100) + 0.25 + random.Float64()/2}
		default:
			outer := i - 10_000
			pos = foundation.Vec2{X: 192.25 + float64(outer%300) + random.Float64()/2, Y: 192.25 + float64(outer/300) + random.Float64()/2}
		}
		spec := entity.Spec{Kind: "benchmark-entity", Position: pos}
		if i < config.Movers {
			spec.Velocity.Y = 0.25
		}
		id, err := space.Spawn(ctx, spec)
		if err != nil {
			return sampleWorld{}, err
		}
		if i == 0 && config.Movers > 0 {
			result.mover, result.before = id, pos
		}
	}
	return result, nil
}

func verifyWorld(ctx context.Context, sample sampleWorld, config Config, ticks int) error {
	diagnostics, err := sample.space.InspectDiagnostics()
	if err != nil {
		return err
	}
	if ticks == 0 || diagnostics.EntityCount != config.Entities || diagnostics.OpenObservers != 0 || uint64(diagnostics.Tick) != uint64(ticks) ||
		time.Duration(diagnostics.SimTime) != time.Duration(ticks)*TickInterval {
		return errors.New("Runtime diagnostics differ from the measured workload")
	}
	if sample.mover == 0 {
		return nil
	}
	detail, err := sample.space.InspectEntity(ctx, sample.mover)
	if err != nil {
		return err
	}
	expected := sample.before.Y + (time.Duration(ticks)*TickInterval).Seconds()*0.25
	if detail.Position.X != sample.before.X || math.Abs(detail.Position.Y-expected) > 1e-8 {
		return errors.New("moving entity did not follow the expected Runtime trajectory")
	}
	return nil
}

func percentiles(samples []int64) Latency {
	if len(samples) == 0 {
		return Latency{}
	}
	slices.Sort(samples)
	at := func(p int) int64 { return samples[(len(samples)*p+99)/100-1] }
	return Latency{Samples: len(samples), P50NS: at(50), P95NS: at(95), P99NS: at(99)}
}
