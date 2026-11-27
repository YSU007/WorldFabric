package gateway

import (
	"context"
	"net/http"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
)

type observedExpiryGame struct {
	expiryTestGame
	views, releases []profile.Observer
}

func (g *observedExpiryGame) ObserveSession(ctx context.Context, id foundation.EntityID,
	previous map[foundation.EntityID]struct{}, observer *profile.Observer,
) ([]entity.View, error) {
	g.views = append(g.views, *observer)
	return g.Observe(ctx, id, previous)
}

func (g *observedExpiryGame) ReleaseObservation(_ context.Context, observer *profile.Observer) {
	g.releases = append(g.releases, *observer)
}

func TestObservedGatewayReleasesIdleSessionBeforeDespawnRetry(t *testing.T) {
	const ttl = time.Second
	game := &observedExpiryGame{}
	game.leave = func(context.Context, foundation.EntityID) error {
		if len(game.releases) != 1 {
			t.Fatal("idle observation was not released before despawn")
		}
		return profile.ErrCapacity
	}
	g, err := New(game, Config{JoinToken: joinSecret, MaxSessions: 1, IdleTTL: ttl, RetainRemoteRegions: true})
	if err != nil {
		t.Fatal(err)
	}
	clock := &idleTestClock{}
	g.now = clock.now
	player := joinPlayer(t, g)
	observePlayer(t, g, player.Token, ObserveRequest{})
	observePlayer(t, g, player.Token, ObserveRequest{})
	if len(game.views) != 2 || game.views[0].ID == "" || game.views[0].ID != game.views[1].ID ||
		game.views[0].Serial != 1 || game.views[1].Serial != 2 {
		t.Fatalf("session did not establish stable sequenced observations: %+v", game.views)
	}
	clock.ticks.Add(int64(ttl))
	g.expireIdle(context.Background())
	if g.SessionCount() != 1 || len(game.releases) != 1 || game.releases[0].ID != game.views[0].ID ||
		game.releases[0].Serial != 3 {
		t.Fatalf("failed despawn lost the session slot or omitted release: %+v", game.releases)
	}
	assertStatus(t, request(g, "/v1/observe", player.Token, "{}"), http.StatusUnauthorized)
	clock.ticks.Add(int64(2 * ttl))
	g.expireIdle(context.Background())
	if len(game.releases) != 1 {
		t.Fatal("despawn retry repeated an already issued release")
	}
}
