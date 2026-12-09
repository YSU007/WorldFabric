package mmo

import (
	"context"

	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/ctxlock"
)

func (g *Game) registerPlayerObservation(observer *PlayerObservation) {
	g.playerObserversMu.Lock()
	defer g.playerObserversMu.Unlock()
	if len(g.playerObservers) >= profile.MaxPlayerObserverCenters {
		g.untrackedObservers++
		return
	}
	if g.playerObservers == nil {
		g.playerObservers = make(map[*PlayerObservation]struct{})
	}
	g.playerObservers[observer] = struct{}{}
}

func (g *Game) unregisterPlayerObservation(observer *PlayerObservation) {
	g.playerObserversMu.Lock()
	defer g.playerObserversMu.Unlock()
	if _, tracked := g.playerObservers[observer]; tracked {
		delete(g.playerObservers, observer)
	} else {
		g.untrackedObservers--
	}
}

func (g *Game) PlayerObserverCenters(ctx context.Context) (profile.PlayerObserverCenters, error) {
	if err := ctxlock.RLock(ctx, &g.playerObserversMu); err != nil {
		return profile.PlayerObserverCenters{}, err
	}
	open := uint64(len(g.playerObservers)) + g.untrackedObservers
	observers := make([]*PlayerObservation, 0, len(g.playerObservers))
	for observer := range g.playerObservers {
		observers = append(observers, observer)
	}
	g.playerObserversMu.RUnlock()

	sample := profile.PlayerObserverCenters{Open: open, Centers: make([]profile.PlayerObserverCenter, 0, len(observers))}
	for _, observer := range observers {
		if err := ctx.Err(); err != nil {
			return profile.PlayerObserverCenters{}, err
		}
		if !observer.mu.TryLock() {
			continue
		}
		ready := !observer.closed && observer.last.Sequence != 0 && observer.last.Geometry.Valid()
		center := profile.PlayerObserverCenter{Position: observer.last.Geometry.Center, At: observer.last.SampledAt}
		observer.mu.Unlock()
		if ready && g.player(observer.entity) != nil {
			sample.Centers = append(sample.Centers, center)
		}
	}
	return sample, ctx.Err()
}
