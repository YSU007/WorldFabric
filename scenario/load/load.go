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
	RuntimeOnly                        = "runtime-only"
	ManagementIdle                     = "management-idle"
	ManagementLive                     = "management-live"
	StudioIdle                         = "studio-idle"
	StudioStream                       = "studio-stream"
	ClusteredLayout                    = "clustered"
	MillionEntities                    = 1_000_000
	WorldID         foundation.WorldID = "bench-world"
	SpaceID         foundation.SpaceID = "bench-space"
	TickInterval                       = 50 * time.Millisecond
	entitiesPerTile                    = 1000
	tileWidth                          = 1024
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

	allowMillion bool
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

func (c Config) Validate() error {
	switch c.Entities {
	case 1000, 10000, 100000:
	case MillionEntities:
		if !c.allowMillion {
			return ErrConfig
		}
	default:
		return ErrConfig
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

type Phase struct {
	Mode                 string        `json:"mode"`
	SetupNS              int64         `json:"setupNs"`
	ElapsedNS            int64         `json:"elapsedNs"`
	EngineTicks          int           `json:"engineTicks"`
	TickLatency          Latency       `json:"tickLatency"`
	ManagementLatency    *Latency      `json:"managementLatency,omitempty"`
	ObservedEntities     *int          `json:"observedEntities,omitempty"`
	ViewSamples          int           `json:"viewSamples"`
	PageRequests         int           `json:"pageRequests"`
	JSONBodyBytes        *uint64       `json:"jsonBodyBytes,omitempty"`
	StreamBytes          *uint64       `json:"streamPayloadBytes,omitempty"`
	StreamBytesPerSecond *uint64       `json:"streamPayloadBytesPerSecond,omitempty"`
	StreamSnapshots      int           `json:"streamSnapshots,omitempty"`
	StreamDeltas         int           `json:"streamDeltas,omitempty"`
	StreamLag            *Latency      `json:"streamSampleLag,omitempty"`
	HeapBeforeBytes      uint64        `json:"heapBeforeBytes"`
	HeapAfterBytes       uint64        `json:"heapAfterBytes"`
	RuntimeObservers     *ObserverWork `json:"runtimeObservers,omitempty"`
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

type StreamConnector func(context.Context, v1.Backend, time.Duration) (StreamClient, func(), error)

func RunWithStream(ctx context.Context, config Config, connect StreamConnector) (Report, error) {
	return RunTracked(ctx, config, connect, nil)
}

// RunTracked executes the same benchmark and optionally exposes work already
// completed by its actual Tick and observation consumers.
func RunTracked(ctx context.Context, config Config, connect StreamConnector, tracker *Tracker) (Report, error) {
	if err := config.Validate(); err != nil {
		return Report{}, err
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
	for _, mode := range modes {
		phase, err := measure(ctx, config, mode, connect, tracker.begin(mode))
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
	width := float64((config.Entities + entitiesPerTile - 1) / entitiesPerTile * tileWidth)
	if clustered {
		width = 512
	}
	kernel, err := world.New(world.Config{ID: WorldID, Spaces: []world.SpaceConfig{{
		ID: SpaceID, Cell: "bench-cell", ChunkSize: 32, IndexSize: 8, TickInterval: TickInterval, EventLimit: 32,
		Bounds: foundation.Bounds{Max: foundation.Vec2{X: width, Y: 512}},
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
				X: float64(tile*tileWidth+(slot%100)*8+2) + random.Float64(),
				Y: float64((slot/100)*16+2) + random.Float64(),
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
