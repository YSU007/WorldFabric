package workload

import (
	"context"
	"math"
	"strconv"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/profiles/mmo"
)

type mmoScenario struct {
	*environment
	game      *mmo.Game
	players   []foundation.EntityID
	observers []map[foundation.EntityID]struct{}
	origin    foundation.Vec2
	alongX    bool
	edgeSpan  float64
	velocity  float64
}

func newMMO(e *environment) (*mmoScenario, error) {
	conf := mmo.DefaultConfig()
	conf.Bounds, conf.TickInterval = e.config.bounds, e.config.tick
	conf.AOIMaxEntities = e.config.AOILimit
	game, err := mmo.New(e.runtime, conf)
	if err != nil {
		return nil, err
	}
	pos, alongX, span := crossing(conf.Bounds, e.config.cells)
	return &mmoScenario{
		environment: e, game: game,
		players:   make([]foundation.EntityID, max(e.config.Observers, e.config.Movers)),
		observers: make([]map[foundation.EntityID]struct{}, e.config.Observers),
		origin:    pos, alongX: alongX, edgeSpan: span, velocity: min(8, 1/e.config.tick.Seconds()),
	}, nil
}

// Pick the longest shared edge, which maximizes room to spread the cohort.
func crossing(b foundation.Bounds, cells []partition.Cell) (foundation.Vec2, bool, float64) {
	best, alongX, span := center(b), true, 0.0
	for i, first := range cells {
		for _, second := range cells[i+1:] {
			a, c := first.Bounds, second.Bounds
			if a.Max.X == c.Min.X || c.Max.X == a.Min.X {
				lo, hi := max(a.Min.Y, c.Min.Y), min(a.Max.Y, c.Max.Y)
				if hi-lo > span {
					best = foundation.Vec2{X: max(a.Min.X, c.Min.X), Y: lo + (hi-lo)/2}
					alongX, span = true, hi-lo
				}
			}
			if a.Max.Y == c.Min.Y || c.Max.Y == a.Min.Y {
				lo, hi := max(a.Min.X, c.Min.X), min(a.Max.X, c.Max.X)
				if hi-lo > span {
					best = foundation.Vec2{X: lo + (hi-lo)/2, Y: max(a.Min.Y, c.Min.Y)}
					alongX, span = false, hi-lo
				}
			}
		}
	}
	if span == 0 {
		span = b.Max.Y - b.Min.Y
	}
	return best, alongX, span
}

func (s *mmoScenario) seed(ctx context.Context) error {
	spawnNPC := s.game.AddStaticNPC
	if s.config.NPCPatrol {
		spawnNPC = s.game.AddNPC
	}
	for i := range s.config.Entities {
		if err := ctx.Err(); err != nil {
			return err
		}
		position := s.point()
		switch {
		case s.config.Distribution == "cross" && i < len(s.players):
			position = s.origin
			spread := (s.random.Float64() - .5) * min(s.edgeSpan, 28) * .75
			displacement := s.velocity * s.config.tick.Seconds() / 2
			if s.alongX {
				position.X -= displacement
				position.Y += spread
			} else {
				position.Y -= displacement
				position.X += spread
			}
			position = clip(s.config.bounds, position)
		case s.config.Distribution == "hotspot":
			position = s.near(s.origin, math.Min(11, s.edgeSpan/3))
		}
		name := "bot-" + strconv.Itoa(i)
		if i < len(s.players) {
			id, err := measure(&s.setup, "join_player", func() (foundation.EntityID, error) {
				return s.game.Join(ctx, profile.JoinRequest{Name: name, Position: position})
			})
			if err != nil {
				return err
			}
			s.players[i] = id
			if i < s.config.Movers {
				s.moverIDs = append(s.moverIDs, id)
			}
		} else {
			if _, err := measure(&s.setup, "spawn_npc", func() (foundation.EntityID, error) { return spawnNPC(ctx, name, position) }); err != nil {
				return err
			}
		}
		s.report.Spawned++
	}
	return nil
}

func (s *mmoScenario) step(ctx context.Context, round int) {
	requestID := intent("input", round)
	for _, id := range s.moverIDs {
		if ctx.Err() != nil {
			return
		}
		input := profile.InputRequest{ID: requestID, Velocity: s.velocityAt(round)}
		start := time.Now()
		err := s.game.Input(ctx, id, input)
		s.work.record("input", time.Since(start), err)
	}
	start := time.Now()
	err := s.game.Step(ctx)
	s.work.record("profile_tick", time.Since(start), err)
	observe := s.game.Observe
	if s.config.BatchAOI && len(s.observers) > 0 {
		frame, err := measure(&s.work, "observation_frame", func() (*mmo.ObservationFrame, error) {
			return s.game.OpenObservationFrame(ctx)
		})
		if err != nil {
			return
		}
		observe = frame.Observe
	}
	for i, seen := range s.observers {
		if ctx.Err() != nil {
			return
		}
		views, err := measure(&s.work, "observe", func() ([]entity.View, error) {
			return observe(ctx, s.players[i], seen)
		})
		if err != nil {
			continue
		}
		if seen == nil {
			seen = make(map[foundation.EntityID]struct{}, len(views))
			s.observers[i] = seen
		} else {
			clear(seen)
		}
		for _, view := range views {
			seen[view.ID] = struct{}{}
		}
		s.report.VisibleItems += uint64(len(views))
	}
}

func (s *mmoScenario) velocityAt(round int) foundation.Vec2 {
	switch s.config.Distribution {
	case "cross":
		v := s.velocity
		if round%2 == 1 {
			v = -v
		}
		if s.alongX {
			return foundation.Vec2{X: v}
		}
		return foundation.Vec2{Y: v}
	case "walk", "hotspot":
		direction := s.random.Float64() * 2 * math.Pi
		sin, cos := math.Sincos(direction)
		return foundation.Vec2{X: cos * s.velocity, Y: sin * s.velocity}
	default:
		return foundation.Vec2{X: 2}
	}
}
