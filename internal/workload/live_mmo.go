package workload

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"strconv"
	"sync"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/profiles/mmo"
)

// LiveCrossing describes the shared boundary between two managed Cells.
type LiveCrossing struct {
	X      float64
	Center float64
	Span   float64
}

const (
	LiveRandomWalk      = "random-walk"
	LiveCrossCell       = "cross-cell"
	LiveDynamicHotspots = "dynamic-hotspots"
	LiveCityMigration   = "city-migration"
	LiveAOIStress       = "aoi-stress"
	LiveLivingMMO       = "living-mmo"
)

const MaxLivePlayerObservers = 1024

type LiveMMOConfig struct {
	Behavior      string
	InputInterval time.Duration
	StartMoving   bool
	Crossing      *LiveCrossing
	Observers     int
	Players       int
	Movers        int
	Seed          int64
	MinSpeed      float64
	MaxSpeed      float64
}

// LiveMMO owns the server-driven MMO workload. The Runtime owns its players,
// movement and authority. Advance calls are serial and join all their work
// before returning so that intents cannot overlap between rounds.
type LiveMMO struct {
	game              *mmo.Game
	runtime           profile.Runtime
	bounds            foundation.Bounds
	targets           []foundation.Vec2
	directed          []bool
	crossed           []bool
	config            LiveMMOConfig
	ids               []foundation.EntityID
	observerMu        sync.RWMutex
	controlMu         sync.RWMutex
	control           *liveControlLease
	observers         map[foundation.EntityID]*liveObservation
	observationClosed bool
	observerEvents    *runtimeevents.Journal
	random            *rand.Rand
	velocities        []foundation.Vec2
	round             uint64
}

func SpawnLiveMMO(ctx context.Context, runtime profile.Runtime, gameConfig mmo.Config, config LiveMMOConfig,
	onSpawn func(int),
) (*LiveMMO, error) {
	if config.InputInterval <= 0 || config.Players < 1 || config.Players > 10_000 ||
		config.Observers < 0 || config.Observers > config.Players || config.Observers > MaxLivePlayerObservers || config.Movers < 1 || config.Movers > config.Players ||
		!(config.MinSpeed > 0 && config.MinSpeed <= config.MaxSpeed && config.MaxSpeed <= gameConfig.MaxSpeed) ||
		!gameConfig.Bounds.Valid() || gameConfig.Bounds.Min.X == gameConfig.Bounds.Max.X || gameConfig.Bounds.Min.Y == gameConfig.Bounds.Max.Y {
		return nil, errors.New("invalid continuous MMO workload")
	}
	game, err := mmo.New(runtime, gameConfig)
	if err != nil {
		return nil, err
	}
	random := rand.New(rand.NewSource(config.Seed))
	live := &LiveMMO{game: game, runtime: runtime, bounds: gameConfig.Bounds, config: config,
		random: random, ids: make([]foundation.EntityID, config.Players), velocities: make([]foundation.Vec2, config.Movers),
		targets: make([]foundation.Vec2, config.Movers), directed: make([]bool, config.Movers), crossed: make([]bool, config.Movers)}
	bounds := gameConfig.Bounds
	for index := range live.ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		position := clip(bounds, foundation.Vec2{
			X: bounds.Min.X + random.Float64()*(bounds.Max.X-bounds.Min.X),
			Y: bounds.Min.Y + random.Float64()*(bounds.Max.Y-bounds.Min.Y),
		})
		switch live.behavior(index) {
		case LiveCityMigration:
			position.X = bounds.Min.X + (bounds.Max.X-bounds.Min.X)*(.15+.15*random.Float64())
		case LiveAOIStress:
			center := live.at(.5, .5)
			position = clip(bounds, foundation.Vec2{X: center.X + (random.Float64()-.5)*36, Y: center.Y + (random.Float64()-.5)*36})
		}
		if edge := config.Crossing; edge != nil {
			position = foundation.Vec2{X: edge.X - config.MinSpeed*gameConfig.TickInterval.Seconds(),
				Y: edge.Center + (random.Float64()-.5)*edge.Span*.75}
		}
		var initialVelocity foundation.Vec2
		if config.StartMoving && index < config.Movers {
			speed := config.MinSpeed + random.Float64()*(config.MaxSpeed-config.MinSpeed)
			sine, cosine := math.Sincos(2 * math.Pi * random.Float64())
			initialVelocity = foundation.Vec2{X: cosine * speed, Y: sine * speed}
		}
		id, err := game.JoinWithInitialVelocity(ctx, profile.JoinRequest{Name: fmt.Sprintf("Player-%06d", index+1), Position: position}, initialVelocity)
		if err != nil {
			return nil, fmt.Errorf("join MMO player %d: %w", index+1, err)
		}
		live.ids[index] = id
		if onSpawn != nil {
			onSpawn(index + 1)
		}
	}
	if err := live.openObservations(ctx, config.Observers); err != nil {
		return nil, fmt.Errorf("open MMO player observations: %w", err)
	}
	return live, nil
}

func (p *LiveMMO) PlayerCount() int { return len(p.ids) }

func (p *LiveMMO) PlayerByJoinOrder(index int) foundation.EntityID {
	if index < 0 || index >= len(p.ids) {
		return 0
	}
	return p.ids[index]
}

// Advance submits a new velocity through the normal MMO input contract. A
// seeded PRNG is consumed in player order before the bounded dispatch, so
// transport scheduling does not change the offered velocities.
func (p *LiveMMO) Advance(ctx context.Context) (int, int, error) {
	p.round++
	for i := range p.velocities {
		speed := p.config.MinSpeed + p.random.Float64()*(p.config.MaxSpeed-p.config.MinSpeed)
		sine, cosine := math.Sincos(2 * math.Pi * p.random.Float64())
		p.velocities[i] = foundation.Vec2{X: cosine * speed, Y: sine * speed}
		p.targets[i], p.directed[i] = p.target(i)
		if p.config.Crossing != nil {
			p.directed[i] = true
		}
	}
	return p.apply(ctx)
}

// Halt stops automatic movement through the same MMO input path without
// pausing world time, entity simulation, or observation.
func (p *LiveMMO) Halt(ctx context.Context) (int, int, error) {
	p.round++
	clear(p.velocities)
	clear(p.directed)
	return p.apply(ctx)
}

func (p *LiveMMO) apply(ctx context.Context) (int, int, error) {
	requestID := "live-walk-" + strconv.FormatUint(p.round, 10)
	result := make([]error, len(p.velocities))
	skipped := make([]bool, len(p.velocities))
	runParallelOperations(ctx, len(p.velocities), 8, func(i int) {
		p.controlMu.RLock()
		defer p.controlMu.RUnlock()
		if p.control != nil && p.control.player == p.ids[i] {
			skipped[i] = true
			return
		}
		velocity := p.velocities[i]
		if p.directed[i] {
			view, err := p.runtime.View(ctx, p.ids[i])
			if err != nil {
				result[i] = err
				return
			}
			target := p.targets[i]
			speed := math.Hypot(velocity.X, velocity.Y)
			if crossing := p.config.Crossing; crossing != nil {
				const clearance = 1.5
				if p.crossed[i] && view.Position.X <= crossing.X-clearance {
					p.crossed[i] = false
				}
				if !p.crossed[i] && view.Position.X >= crossing.X+clearance {
					p.crossed[i] = true
				}
				offset := 3.0
				if p.crossed[i] {
					offset = -offset
				}
				target = foundation.Vec2{X: crossing.X + offset, Y: view.Position.Y}
				speed = p.config.MaxSpeed
			}
			velocity = liveVelocityToward(view.Position, target, speed, p.config.InputInterval)
		}
		input := profile.InputRequest{ID: requestID, Velocity: velocity}
		result[i] = p.game.Input(ctx, p.ids[i], input)
		// A timed-out command may already have committed. Reuse the same
		// operation ID and velocity for a bounded receipt retry.
		for _, delay := range [...]time.Duration{125 * time.Millisecond, 375 * time.Millisecond} {
			if !errors.Is(result[i], context.DeadlineExceeded) || ctx.Err() != nil {
				break
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(delay):
				result[i] = p.game.Input(ctx, p.ids[i], input)
			}
		}
	})
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	accepted, rejected := 0, 0
	var firstErr error
	for index, err := range result {
		if skipped[index] {
			continue
		}
		if err == nil {
			accepted++
		} else {
			rejected++
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return accepted, rejected, firstErr
}

func (p *LiveMMO) behavior(index int) string {
	if p.config.Behavior != LiveLivingMMO {
		return p.config.Behavior
	}
	return [...]string{LiveRandomWalk, LiveDynamicHotspots, LiveCityMigration, LiveAOIStress}[index%4]
}

func (p *LiveMMO) at(x, y float64) foundation.Vec2 {
	return foundation.Vec2{
		X: p.bounds.Min.X + (p.bounds.Max.X-p.bounds.Min.X)*x,
		Y: p.bounds.Min.Y + (p.bounds.Max.Y-p.bounds.Min.Y)*y,
	}
}

func (p *LiveMMO) target(index int) (foundation.Vec2, bool) {
	width := p.bounds.Max.X - p.bounds.Min.X
	travelRounds := max(uint64(4), uint64(math.Ceil(width/p.config.MaxSpeed/p.config.InputInterval.Seconds())))
	phase := (p.round - 1) / travelRounds
	switch p.behavior(index) {
	case LiveDynamicHotspots:
		point := [...]foundation.Vec2{p.at(.25, .25), p.at(.75, .5), p.at(.4, .75)}[(uint64(index%3)+phase)%3]
		return point, true
	case LiveCityMigration:
		return p.at(.25+.5*float64((phase+1)%2), .2+.6*float64(index%11)/10), true
	case LiveAOIStress:
		center := p.at(.5, .5)
		angle := 2 * math.Pi * float64(index%37) / 37
		offset := 14.0
		if (p.round/3)%2 != 0 {
			offset = 3
		}
		return foundation.Vec2{X: center.X + offset*math.Cos(angle), Y: center.Y + offset*math.Sin(angle)}, true
	default:
		return foundation.Vec2{}, false
	}
}

func liveVelocityToward(from, target foundation.Vec2, speed float64, interval time.Duration) foundation.Vec2 {
	x, y := target.X-from.X, target.Y-from.Y
	distance := math.Hypot(x, y)
	if distance == 0 {
		return foundation.Vec2{}
	}
	ratio := min(speed/distance, 1/interval.Seconds())
	return foundation.Vec2{X: x * ratio, Y: y * ratio}
}
