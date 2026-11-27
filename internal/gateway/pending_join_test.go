package gateway

import (
	"bytes"
	"context"
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
)

type uncertainClaimGame struct {
	fakeGame
	grant    profile.JoinGrant
	claimant string
	leaves   int
}

func (g *uncertainClaimGame) CreatePendingJoin(context.Context, string, profile.JoinRequest, time.Duration) (profile.JoinGrant, error) {
	return g.grant, nil
}

func (g *uncertainClaimGame) LookupPendingJoin(context.Context, string) (profile.JoinGrant, bool, error) {
	return g.grant, true, nil
}

func (g *uncertainClaimGame) ClaimPendingJoin(_ context.Context, _ string, _ foundation.EntityID, claimant string) (profile.JoinGrant, error) {
	if g.claimant == "" {
		g.claimant = claimant
		g.grant.State = profile.JoinClaimed
		return profile.JoinGrant{}, io.ErrUnexpectedEOF
	}
	if claimant != g.claimant {
		return profile.JoinGrant{}, profile.ErrConflict
	}
	return g.grant, nil
}

func (g *uncertainClaimGame) Leave(context.Context, foundation.EntityID) error {
	g.leaves++
	return nil
}

func TestPendingJoinSweepsUncertainClaimWithoutIdleExpiry(t *testing.T) {
	clock := &idleTestClock{}
	game := &uncertainClaimGame{
		grant: profile.JoinGrant{Entity: 1, State: profile.JoinPending, Deadline: clock.now().Add(time.Second)},
	}
	g, err := New(game, Config{
		JoinToken: joinSecret, MaxSessions: 1, JoinReserveTTL: time.Second,
		JoinRecoverySecret: bytes.Repeat([]byte{11}, 32),
	})
	if err != nil {
		t.Fatal(err)
	}
	g.now = clock.now
	r := httptest.NewRequest(http.MethodPost, "/v2/join", strings.NewReader(`{"name":"pilot"}`))
	r.Header.Set("Authorization", "Bearer "+joinSecret)
	r.Header.Set(JoinRecoveryKeyHeader, base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{22}, 32)))
	out := httptest.NewRecorder()
	g.ServeHTTP(out, r)
	assertStatus(t, out, http.StatusOK)
	reserved := decodeResponse[PendingJoinResponse](t, out)
	assertStatus(t, request(g, "/v1/input", reserved.Token, `{"id":"unauthorized"}`), http.StatusConflict)
	assertStatus(t, request(g, "/v2/claim", reserved.Token, "{}"), http.StatusServiceUnavailable)
	if game.claimant == "" || !reserved.ClaimRequired || game.leaves != 0 {
		t.Fatal("expected a committed background claim before its response was lost")
	}
	clock.ticks.Add(int64(time.Second))
	g.expireIdle(context.Background())
	if g.SessionCount() != 0 || game.leaves != 1 {
		t.Fatalf("abandoned claim left a local session: slots=%d leaves=%d", g.SessionCount(), game.leaves)
	}
	assertStatus(t, request(g, "/v1/input", reserved.Token, `{"id":"expired"}`), http.StatusUnauthorized)
}
