package gateway

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"math"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
)

func (g *Gateway) observeSession(ctx context.Context, player *session, previous map[foundation.EntityID]struct{}) ([]entity.View, error) {
	if g.observationGame == nil {
		return g.game.Observe(ctx, player.entity, previous)
	}
	if player.observer.ID == "" {
		var nonce [16]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return nil, err
		}
		player.observer.ID = hex.EncodeToString(nonce[:])
	}
	// Reserve the final serial for release.
	if player.observer.Serial >= math.MaxUint64-1 {
		return nil, profile.ErrCapacity
	}
	player.observer.Serial++
	return g.observationGame.ObserveSession(ctx, player.entity, previous, &player.observer)
}

func (g *Gateway) releaseObservation(ctx context.Context, player *session) {
	if g.observationGame != nil && player.observer.ID != "" {
		player.observer.Serial++
		g.observationGame.ReleaseObservation(ctx, &player.observer)
		player.observer = profile.Observer{}
	}
}
