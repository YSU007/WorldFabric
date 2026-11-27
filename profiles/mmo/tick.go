package mmo

import (
	"cmp"
	"context"
	"errors"
	"math"
	"slices"
	"strconv"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

type patrol struct {
	origin   foundation.Vec2
	waypoint int
	velocity foundation.Vec2
}

type patrolTurn struct {
	id       foundation.EntityID
	expected foundation.Version
	next     patrol
	remove   bool
	setSpeed bool
	conflict bool
}

type tickPlan struct {
	id     string
	next   int
	patrol []patrolTurn
}

// Step applies the next deterministic patrol intents and advances the runtime.
// A partial failure before Advance retains the exact unacknowledged intent.
func (g *Game) Step(ctx context.Context) error {
	g.stepMu.Lock()
	defer g.stepMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if g.pending == nil {
		if g.tick == math.MaxUint64 {
			return ErrTickExhausted
		}
		plan, err := g.prepareTick(ctx)
		if err != nil {
			return err
		}
		g.pending = plan
	}
	plan := g.pending
	for plan.next < len(plan.patrol) {
		turn := &plan.patrol[plan.next]
		if turn.setSpeed {
			err := g.applyPatrol(ctx, plan.id, turn)
			switch {
			case errors.Is(err, entity.ErrNotFound):
				turn.remove = true
			case errors.Is(err, entity.ErrVersionConflict):
				turn.conflict = true
			case err != nil:
				return err
			}
		}
		plan.next++
	}
	// Commands are already admitted. The runtime may report an individual
	// event failure after advancing, so retire this intent plan once invoked.
	err := g.runtime.Advance(ctx)
	g.mu.Lock()
	for _, turn := range plan.patrol {
		if turn.remove {
			delete(g.npcs, turn.id)
		} else if !turn.conflict {
			g.npcs[turn.id] = turn.next
		}
	}
	g.mu.Unlock()
	g.tick++
	g.pending = nil
	return err
}

func (g *Game) applyPatrol(ctx context.Context, tickID string, turn *patrolTurn) error {
	command := entity.Command{Target: turn.id, Kind: entity.SetVelocity, Vector: turn.next.velocity}
	if g.system != nil {
		command.ExpectedVersion = turn.expected
		return g.system.ApplySystem(ctx, command)
	}
	command.ExpectedViewVersion = turn.expected
	return g.runtime.Apply(ctx, operationID("patrol", turn.id, tickID), command)
}

func (g *Game) patrolView(ctx context.Context, id foundation.EntityID) (entity.View, foundation.Version, error) {
	if g.system != nil {
		return g.system.SystemView(ctx, id)
	}
	view, err := g.runtime.View(ctx, id)
	return view, view.Version, err
}

func (g *Game) prepareTick(ctx context.Context) (*tickPlan, error) {
	g.mu.RLock()
	turns := make([]patrolTurn, 0, len(g.npcs))
	for id, route := range g.npcs {
		turns = append(turns, patrolTurn{id: id, next: route})
	}
	g.mu.RUnlock()
	slices.SortFunc(turns, func(a, b patrolTurn) int { return cmp.Compare(a.id, b.id) })
	for i := range turns {
		turn := &turns[i]
		view, version, err := g.patrolView(ctx, turn.id)
		if errors.Is(err, entity.ErrNotFound) {
			turn.remove = true
			continue
		}
		if err != nil {
			return nil, err
		}
		if view.ID != turn.id || view.Kind != KindNPC || version == 0 || !view.Position.Valid() {
			return nil, ErrTarget
		}
		turn.expected = version
		before := turn.next.velocity
		var desired foundation.Vec2
		if hp, valid := health(view); valid && hp > 0 {
			turn.next.waypoint, desired = g.patrolVelocity(turn.next, view.Position)
		}
		turn.next.velocity = desired
		turn.setSpeed = before != desired
	}
	return &tickPlan{id: strconv.FormatUint(g.tick+1, 10), patrol: turns}, nil
}

var waypoints = [...]foundation.Vec2{
	{X: 1}, {X: 1, Y: 1}, {X: -1, Y: 1}, {X: -1, Y: -1}, {X: 1, Y: -1},
}

func (g *Game) patrolVelocity(route patrol, position foundation.Vec2) (int, foundation.Vec2) {
	speed, radius := g.config.NPCSpeed, g.config.NPCRadius
	if speed == 0 || radius == 0 {
		return route.waypoint, foundation.Vec2{}
	}
	for range waypoints {
		offset := waypoints[route.waypoint]
		target := foundation.Vec2{X: route.origin.X + offset.X*radius, Y: route.origin.Y + offset.Y*radius}
		if b := g.config.Bounds; b != (foundation.Bounds{}) {
			target.X = min(max(b.Min.X, target.X), math.Nextafter(b.Max.X, b.Min.X))
			target.Y = min(max(b.Min.Y, target.Y), math.Nextafter(b.Max.Y, b.Min.Y))
		}
		dx, dy := target.X-position.X, target.Y-position.Y
		dist := math.Hypot(dx, dy)
		if dist > radius*1e-9 && !math.IsInf(dist, 0) {
			move := min(speed, dist/g.config.TickInterval.Seconds())
			return route.waypoint, foundation.Vec2{X: dx / dist * move, Y: dy / dist * move}
		}
		route.waypoint = (route.waypoint + 1) % len(waypoints)
	}
	return route.waypoint, foundation.Vec2{}
}

// Run paces Step at the configured fixed interval until cancellation or error.
func (g *Game) Run(ctx context.Context) error {
	if !g.running.CompareAndSwap(false, true) {
		return ErrRunning
	}
	defer g.running.Store(false)
	ticker := time.NewTicker(g.config.TickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := g.Step(ctx); err != nil {
				return err
			}
		}
	}
}
